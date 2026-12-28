//! Which Claude Code requests the gateway serves, and the request the model sees.
//!
//! Only the main thread's model requests go on. Claude Code's other calls (the summary
//! request of its own compaction, a subagent's requests, token counting, title or quota
//! probes) are refused: the session's history is the runner's to shape, and nothing but
//! the main loop may spend the account on its behalf.
//!
//! A main request reaches the model with the plan's own tool names: Claude Code knows
//! each plan tool by its MCP name, and the gateway renames it (in the tool list, in every
//! earlier tool call of the history, and in `tool_choice`) by the rule in
//! [`crate::claude_code::tool_names`]. The `DeferredToolPlaceholder` tool Claude Code
//! always offers is taken out. A person's prompt or steer that Claude Code holds with the
//! mark the host put in front of it, so Claude Code wouldn't take it for one of its
//! commands, loses that mark ([`crate::claude_code::stream::prompt_text`]). On a session
//! whose host-text rules say so, the note Claude Code adds naming its saved copy of each
//! image is taken out of the request as sent ([`strip_image_notes`]), and so are Claude
//! Code's continuation of an answer a run's output cap cut and the interrupt marker its
//! held request left, merged in front of the next prompt ([`strip_held_continuations`]).
//! On a session Claude Code resumed after a restart cut its turn, the continuation it
//! merges into the message before its resume row is taken out too, from each message the
//! host proves holds that merge ([`strip_resume_continuations`]).
//! Every other byte goes on as Claude Code wrote it.

use super::scan::{self, Edits, Malformed, Span};
use crate::claude_code::journal::held_continuation;
use crate::claude_code::journal::image_note::{self, Block, Change, Notes};
use crate::claude_code::journal::restart_continuation;
use crate::claude_code::stream::prompt_text;
use crate::claude_code::tool_names;
use hyper::{http::request::Parts, HeaderMap, Method};
use serde_json::Value;
use std::collections::BTreeSet;

/// The header that names a subagent on its requests; the main thread's requests lack it.
pub(super) const AGENT_HEADER: &str = "x-claude-code-agent-id";

/// The beta every main-loop request of Claude Code carries. Its own compaction summary
/// request carries every other beta of the main loop, but not this one.
pub(super) const MAIN_LOOP_BETA: &str = "claude-code-20250219";

/// The stub tool Claude Code offers to keep deferred tool loading on. It is never meant
/// to be called, and the plan doesn't offer it, so the model doesn't see it.
pub(crate) const PLACEHOLDER_TOOL: &str = "DeferredToolPlaceholder";

/// Why a request is not one the gateway serves.
pub(super) type NotServed = &'static str;

/// Whether this is a main-thread model request: a `POST` to the Messages endpoint, from
/// the main thread (no subagent header), carrying the main-loop beta and offering tools.
/// A session whose process offers the model no tool at all (`offers_tools` false: one
/// admitted with `tools: []`) sends its main requests with none, so for it the beta alone
/// tells them from its side requests.
pub(super) fn main_thread(
    parts: &Parts,
    body: &Value,
    offers_tools: bool,
) -> Result<(), NotServed> {
    if parts.method != Method::POST || parts.uri.path() != "/v1/messages" {
        return Err("only Claude Code's main-thread model requests are served");
    }
    if parts.headers.contains_key(AGENT_HEADER) {
        return Err("a subagent's requests are not served");
    }
    if !betas(&parts.headers).any(|beta| beta == MAIN_LOOP_BETA) {
        return Err("only Claude Code's main-loop requests are served, not its side requests");
    }
    if offers_tools
        && !body
            .get("tools")
            .and_then(Value::as_array)
            .is_some_and(|tools| !tools.is_empty())
    {
        return Err("a request that offers no tools is not a main-loop request");
    }
    Ok(())
}

/// Every beta named on the request's `anthropic-beta` lines.
pub(super) fn betas(headers: &HeaderMap) -> impl Iterator<Item = &str> {
    headers
        .get_all("anthropic-beta")
        .iter()
        .filter_map(|line| line.to_str().ok())
        .flat_map(|line| line.split(','))
        .map(str::trim)
}

/// A main request as the model sees it.
#[derive(Debug)]
pub(super) struct ModelRequest {
    /// The body to send.
    pub body: Vec<u8>,
    /// The plan tools this request offers, by the names the model sees. A tool call in the
    /// response naming one of them is renamed back for Claude Code.
    pub offered: BTreeSet<String>,
}

/// Rename the plan's tools to the names the model sees, take the placeholder tool out, and
/// take the host's mark off each message's first text, changing only those spans of
/// `body`.
pub(super) fn to_model_names(body: &[u8]) -> Result<ModelRequest, String> {
    let walk = |Malformed(at)| format!("the request body could not be walked at byte {at}");
    let top = scan::object(body, &scan::root(body).map_err(walk)?).map_err(walk)?;
    let mut edits = Edits::default();
    let mut offered = BTreeSet::new();

    if let Some(tools) = scan::member(&top, "tools").filter(|m| scan::is_array(body, &m.value)) {
        let items = scan::array(body, &tools.value).map_err(walk)?;
        let mut removed = Vec::new();
        let mut names = BTreeSet::new();
        for (index, item) in items.iter().enumerate() {
            let Some((span, name)) = named(body, item).map_err(walk)? else {
                continue;
            };
            if name == PLACEHOLDER_TOOL {
                removed.push(index);
                continue;
            }
            let shown = match tool_names::model_name(&name) {
                Some(model) => {
                    edits.replace(span, encoded(model));
                    offered.insert(model.to_owned());
                    model
                }
                None => name.as_str(),
            };
            // Two tools that end up with one name would be refused by the provider, and a
            // call to that name couldn't be told apart in the response.
            if !names.insert(shown.to_owned()) {
                return Err(format!("two tools would reach the model named {shown:?}"));
            }
        }
        for span in scan::removals(&items, &removed) {
            edits.remove(span);
        }
    }

    if let Some(choice) =
        scan::member(&top, "tool_choice").filter(|m| scan::is_object(body, &m.value))
    {
        let fields = scan::object(body, &choice.value).map_err(walk)?;
        let is_tool = scan::member(&fields, "type")
            .and_then(|kind| scan::string(body, &kind.value))
            .is_some_and(|kind| kind == "tool");
        if is_tool {
            rename(body, &fields, &mut edits);
        }
    }

    if let Some(messages) =
        scan::member(&top, "messages").filter(|m| scan::is_array(body, &m.value))
    {
        for message in scan::array(body, &messages.value).map_err(walk)? {
            if !scan::is_object(body, &message) {
                continue;
            }
            let fields = scan::object(body, &message).map_err(walk)?;
            // A person's prompt is a user message's string content or its first text
            // block, and a steer stands at the start of a message's first text: the places
            // the host's mark can stand. The model's own messages hold none.
            let role = scan::member(&fields, "role")
                .and_then(|role| scan::string(body, &role.value))
                .unwrap_or_default();
            let Some(content) = scan::member(&fields, "content") else {
                continue;
            };
            if !scan::is_array(body, &content.value) {
                unmark(body, &role, &content.value, &mut edits);
                continue;
            }
            let mut first_text = true;
            for block in scan::array(body, &content.value).map_err(walk)? {
                if !scan::is_object(body, &block) {
                    continue;
                }
                let fields = scan::object(body, &block).map_err(walk)?;
                let kind =
                    scan::member(&fields, "type").and_then(|kind| scan::string(body, &kind.value));
                match kind.as_deref() {
                    Some("tool_use") => rename(body, &fields, &mut edits),
                    // Claude Code names a tool it was told was added by its own name.
                    Some("tool_addition") => {
                        if let Some(tool) = scan::member(&fields, "tool")
                            .filter(|tool| scan::is_object(body, &tool.value))
                        {
                            let tool = scan::object(body, &tool.value).map_err(walk)?;
                            let reference = scan::member(&tool, "type")
                                .and_then(|kind| scan::string(body, &kind.value))
                                .is_some_and(|kind| kind == "tool_reference");
                            if reference {
                                rename(body, &tool, &mut edits);
                            }
                        }
                    }
                    Some("text") => {
                        let text = scan::member(&fields, "text");
                        if first_text {
                            first_text = false;
                            if let Some(text) = text {
                                unmark(body, &role, &text.value, &mut edits);
                            }
                        }
                        if let Some(text) = text.filter(|_| role == "system") {
                            rename_added(body, &text.value, &mut edits);
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    let body = edits.apply(body).map_err(walk)?;
    Ok(ModelRequest { body, offered })
}

/// Take Claude Code's image notes out of `body`, a request about to be sent, by the
/// session's rule ([`image_note`]), changing only those blocks' bytes: a note that goes is
/// removed with its separator, and the cache marker Claude Code put on it (it marks a
/// request's last block) moves to the nearest block kept before it, so the request keeps
/// its cache breakpoint; a shrunk image's note keeps its block with only its size
/// sentence. On a session whose rule takes notes out of tool results, each `tool_result`
/// block's content is changed the same way. The session-file reader takes the same notes
/// out of every message it reads ([`image_note::Notes::strip_message`]).
pub(super) fn strip_image_notes(body: &[u8], notes: &Notes) -> Result<Vec<u8>, String> {
    strip_blocks(body, notes.takes_tool_results(), |blocks| {
        notes.plan(blocks)
    })
}

/// Take the continuations a run's output cap held out of `body`, a request about to be
/// sent, by the rule the session-file reader takes them out of every message it reads
/// with ([`held_continuation::plan`]): each pair of Claude Code's continuation and the
/// interrupt marker after it, merged in front of a person's prompt, is removed with its
/// separators, and every other byte stays.
pub(super) fn strip_held_continuations(body: &[u8]) -> Result<Vec<u8>, String> {
    strip_blocks(body, false, |blocks| {
        held_continuation::plan(blocks)
            .into_iter()
            .map(|at| (at, Change::Remove))
            .collect()
    })
}

/// A user message of a request that holds a block reading exactly like the continuation
/// Claude Code merges when it resumes a turn a restart cut ([`restart_continuation::plan`]).
pub(super) struct ResumeCandidate {
    /// Its position among the request's messages.
    pub at: usize,
    /// Claude Code's content hash of it ([`crate::claude_code::journal::message_hash`]).
    pub hash: String,
    /// Whether it is the request's last message, an effort setting behind it aside.
    pub last: bool,
}

/// The user messages of `body` that hold the continuation's words after another block.
/// The words alone don't prove a merge: a person can send them in a message that holds
/// another block before them, such as a picture. So these are only candidates, and the
/// gateway takes the block out of the ones the host proves Claude Code merged
/// ([`super::GatewaySessions::resume_merge`]).
pub(super) fn resume_candidates(body: &[u8]) -> Result<Vec<ResumeCandidate>, String> {
    let mut found = Vec::new();
    walk_blocks(body, false, restart_continuation::plan, |at, span, last| {
        found.push((at, span.clone(), last));
        false
    })?;
    found
        .into_iter()
        .map(|(at, span, last)| {
            let message: Value = serde_json::from_slice(&body[span])
                .map_err(|_| "a message of the request is not JSON".to_owned())?;
            Ok(ResumeCandidate {
                at,
                hash: crate::claude_code::journal::message_hash(&message),
                last,
            })
        })
        .collect()
}

/// The positions of the messages of `body` that the host proves hold Claude Code's resume
/// merge, among the candidates [`resume_candidates`] finds.
pub(super) async fn proven_resume_merges(
    sessions: &dyn super::GatewaySessions,
    session_ref: &str,
    body: &[u8],
) -> Result<BTreeSet<usize>, String> {
    let mut merged = BTreeSet::new();
    for candidate in resume_candidates(body)? {
        if sessions
            .resume_merge(session_ref, &candidate.hash, candidate.last)
            .await
        {
            merged.insert(candidate.at);
        }
    }
    Ok(merged)
}

/// Take out of `body`, a request about to be sent, the continuation Claude Code merged into
/// each message at a position in `merged` ([`resume_candidates`]), by the rule the
/// session-file reader uses ([`restart_continuation::plan`]): the block goes with its
/// separator, the line feed its merge added to the text before it goes, and its cache
/// marker moves to that block. So the resumed request is the request the restart cut, byte
/// for byte. Every other message keeps its bytes.
pub(super) fn strip_resume_continuations(
    body: &[u8],
    merged: &BTreeSet<usize>,
) -> Result<Vec<u8>, String> {
    walk_blocks(body, false, restart_continuation::plan, |at, _, _| {
        merged.contains(&at)
    })
}

/// An interrupt marker immediately after a group of tool results in one user message.
/// Claude Code adds one newline when it merges a later user prompt after the marker.
fn submit_interrupt(message: &Value) -> Option<(usize, Vec<&str>)> {
    use crate::claude_code::journal::{host_parts::INTERRUPTED_MARKER, image_note::block_of};
    if message["role"] != "user" {
        return None;
    }
    let mut results = Vec::new();
    for (at, block) in message["content"].as_array()?.iter().enumerate() {
        if block["type"] == "tool_result" {
            results.extend(block["tool_use_id"].as_str());
        } else {
            let marker = matches!(block_of(block), Block::Text(text)
                if text == INTERRUPTED_MARKER || text.strip_suffix('\n') == Some(INTERRUPTED_MARKER));
            if !results.is_empty() && marker {
                return Some((at, results));
            }
            results.clear();
        }
    }
    None
}

pub(super) fn submit_interrupt_candidates(request: &Value) -> Vec<&str> {
    request["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(submit_interrupt)
        .flat_map(|(_, ids)| ids)
        .collect()
}

/// Only a durably counted submit warrants this edit. If a deleted block marked a
/// provider cache breakpoint, move it to the preceding retained block so the request
/// still marks the same history for caching. Leave all other bytes intact.
pub(super) fn strip_submit_interrupts(
    body: Vec<u8>,
    counted: &BTreeSet<String>,
) -> Result<Vec<u8>, String> {
    if counted.is_empty() {
        return Ok(body);
    }
    let walk = |Malformed(at)| format!("the request body could not be walked at byte {at}");
    let top = scan::object(&body, &scan::root(&body).map_err(walk)?).map_err(walk)?;
    let Some(messages) = scan::member(&top, "messages") else {
        return Ok(body);
    };
    let mut edits = Edits::default();
    for message in scan::array(&body, &messages.value).map_err(walk)? {
        let value: Value =
            serde_json::from_slice(&body[message.clone()]).map_err(|error| error.to_string())?;
        let Some((at, ids)) = submit_interrupt(&value) else {
            continue;
        };
        if !ids.iter().any(|id| counted.contains(*id)) {
            continue;
        }
        let fields = scan::object(&body, &message).map_err(walk)?;
        if let Some(content) = scan::member(&fields, "content") {
            let items = scan::array(&body, &content.value).map_err(walk)?;
            edit_blocks(
                &body,
                &items,
                &|_| vec![(at, Change::Remove)],
                &mut || true,
                &mut edits,
            )
            .map_err(walk)?;
        }
    }
    if edits.is_empty() {
        Ok(body)
    } else {
        edits.apply(&body).map_err(walk)
    }
}

/// Change the blocks of each user message of `body` that `plan` names, by position, as
/// [`strip_image_notes`] describes, changing only those blocks' bytes. With `nested`, the
/// content of each `tool_result` block of a user message is planned and changed the same
/// way.
fn strip_blocks(
    body: &[u8],
    nested: bool,
    plan: impl Fn(&[Block<'_>]) -> Vec<(usize, Change)>,
) -> Result<Vec<u8>, String> {
    walk_blocks(body, nested, plan, |_, _, _| true)
}

/// [`strip_blocks`], changing a user message's own blocks only when `admit` says so. It is
/// asked only about a message `plan` names a change in: with the message's position among
/// the request's messages, its bytes' span, and whether it is the last message but for the
/// system messages behind it (Claude Code sets the effort in one). A
/// `tool_result`'s content, planned with `nested`, is always admitted.
fn walk_blocks(
    body: &[u8],
    nested: bool,
    plan: impl Fn(&[Block<'_>]) -> Vec<(usize, Change)>,
    mut admit: impl FnMut(usize, &Span, bool) -> bool,
) -> Result<Vec<u8>, String> {
    let walk = |Malformed(at)| format!("the request body could not be walked at byte {at}");
    let top = scan::object(body, &scan::root(body).map_err(walk)?).map_err(walk)?;
    let mut edits = Edits::default();
    let Some(messages) = scan::member(&top, "messages").filter(|m| scan::is_array(body, &m.value))
    else {
        return Ok(body.to_vec());
    };
    let messages = scan::array(body, &messages.value).map_err(walk)?;
    let role = |message: &Span| -> Option<String> {
        let fields = scan::object(body, message).ok()?;
        scan::string(body, &scan::member(&fields, "role")?.value)
    };
    let last = messages
        .iter()
        .rposition(|message| role(message).as_deref() != Some("system"));
    for (at, message) in messages.into_iter().enumerate() {
        if !scan::is_object(body, &message) {
            continue;
        }
        let fields = scan::object(body, &message).map_err(walk)?;
        let user = scan::member(&fields, "role")
            .and_then(|role| scan::string(body, &role.value))
            .is_some_and(|role| role == "user");
        let Some(content) = scan::member(&fields, "content")
            .filter(|content| user && scan::is_array(body, &content.value))
        else {
            continue;
        };
        let items = scan::array(body, &content.value).map_err(walk)?;
        let mut admitted = || admit(at, &message, Some(at) == last);
        edit_blocks(body, &items, &plan, &mut admitted, &mut edits).map_err(walk)?;
        if !nested {
            continue;
        }
        for item in &items {
            if !scan::is_object(body, item) {
                continue;
            }
            let fields = scan::object(body, item).map_err(walk)?;
            let result = scan::member(&fields, "type")
                .and_then(|kind| scan::string(body, &kind.value))
                .is_some_and(|kind| kind == "tool_result");
            let Some(content) = scan::member(&fields, "content")
                .filter(|content| result && scan::is_array(body, &content.value))
            else {
                continue;
            };
            let blocks = scan::array(body, &content.value).map_err(walk)?;
            edit_blocks(body, &blocks, &plan, &mut || true, &mut edits).map_err(walk)?;
        }
    }
    if edits.is_empty() {
        return Ok(body.to_vec());
    }
    edits.apply(body).map_err(walk)
}

/// Add to `edits` the changes `plan` names among `items`, one list of blocks of `body`,
/// when there are some and `admit` agrees.
fn edit_blocks(
    body: &[u8],
    items: &[Span],
    plan: &impl Fn(&[Block<'_>]) -> Vec<(usize, Change)>,
    admit: &mut dyn FnMut() -> bool,
    edits: &mut Edits,
) -> Result<(), Malformed> {
    // Each block's kind, its members, and the text of a whole text block.
    let mut members = Vec::with_capacity(items.len());
    let mut texts: Vec<Option<String>> = Vec::with_capacity(items.len());
    let mut kinds = Vec::with_capacity(items.len());
    for item in items {
        let fields = if scan::is_object(body, item) {
            scan::object(body, item)?
        } else {
            Vec::new()
        };
        let kind = scan::member(&fields, "type").and_then(|kind| scan::string(body, &kind.value));
        let whole = fields
            .iter()
            .all(|member| image_note::TEXT_MEMBERS.contains(&member.key.as_str()));
        texts.push(
            scan::member(&fields, "text")
                .filter(|_| whole && kind.as_deref() == Some("text"))
                .and_then(|text| scan::string(body, &text.value)),
        );
        kinds.push(kind);
        members.push(fields);
    }
    let blocks: Vec<Block<'_>> = kinds
        .iter()
        .zip(&texts)
        .map(|(kind, text)| match (kind.as_deref(), text) {
            (Some("image"), _) => Block::Image,
            (Some("document"), _) => Block::Document,
            (Some("text"), Some(text)) => Block::Text(text),
            _ => Block::Other,
        })
        .collect();
    let changes = plan(&blocks);
    if changes.is_empty() || !admit() {
        return Ok(());
    }
    let removed: Vec<usize> = changes
        .iter()
        .filter(|(_, change)| *change == Change::Remove)
        .map(|(at, _)| *at)
        .collect();
    for (at, change) in &changes {
        if let Change::Text(text) = change {
            if let Some(literal) = scan::member(&members[*at], "text") {
                edits.replace(literal.value.clone(), encoded(text));
            }
        }
    }
    let mut marked = Vec::new();
    for &at in &removed {
        let Some(marker) = scan::member(&members[at], "cache_control") else {
            continue;
        };
        let Some(kept) = (0..at).rev().find(|before| !removed.contains(before)) else {
            continue;
        };
        if marked.contains(&kept) || scan::member(&members[kept], "cache_control").is_some() {
            continue;
        }
        marked.push(kept);
        let mut added = br#","cache_control":"#.to_vec();
        added.extend_from_slice(&body[marker.value.clone()]);
        let close = items[kept].end - 1;
        edits.replace(close..close, added);
    }
    for span in scan::removals(items, &removed) {
        edits.remove(span);
    }
    Ok(())
}

/// Take out of `body`, a request about to be sent, every `thinking` block whose
/// `signature` and every `redacted_thinking` block whose `data` is in `retired`: the
/// signed reasoning the session's signed floor leaves out of every request (llm-runner
/// §11.1.1, [`super::GatewaySessions::signed_floor`]). Only those blocks' bytes change: each
/// goes with its separator, and a message left with no block goes the same way. A
/// signature names its block wherever the rendering left it, so this runs on the request
/// as rendered.
pub(super) fn strip_signed(body: &[u8], retired: &BTreeSet<String>) -> Result<Vec<u8>, String> {
    if retired.is_empty() {
        return Ok(body.to_vec());
    }
    let walk = |Malformed(at)| format!("the request body could not be walked at byte {at}");
    let top = scan::object(body, &scan::root(body).map_err(walk)?).map_err(walk)?;
    let Some(messages) = scan::member(&top, "messages").filter(|m| scan::is_array(body, &m.value))
    else {
        return Ok(body.to_vec());
    };
    let mut edits = Edits::default();
    let items = scan::array(body, &messages.value).map_err(walk)?;
    let mut emptied = Vec::new();
    for (at, message) in items.iter().enumerate() {
        if !scan::is_object(body, message) {
            continue;
        }
        let fields = scan::object(body, message).map_err(walk)?;
        let Some(content) =
            scan::member(&fields, "content").filter(|content| scan::is_array(body, &content.value))
        else {
            continue;
        };
        let blocks = scan::array(body, &content.value).map_err(walk)?;
        let mut removed = Vec::new();
        for (index, block) in blocks.iter().enumerate() {
            if !scan::is_object(body, block) {
                continue;
            }
            let fields = scan::object(body, block).map_err(walk)?;
            let kind =
                scan::member(&fields, "type").and_then(|kind| scan::string(body, &kind.value));
            let seal = match kind.as_deref() {
                Some("thinking") => "signature",
                Some("redacted_thinking") => "data",
                _ => continue,
            };
            if scan::member(&fields, seal)
                .and_then(|seal| scan::string(body, &seal.value))
                .is_some_and(|seal| retired.contains(&seal))
            {
                removed.push(index);
            }
        }
        if !blocks.is_empty() && removed.len() == blocks.len() {
            emptied.push(at);
            continue;
        }
        for span in scan::removals(&blocks, &removed) {
            edits.remove(span);
        }
    }
    for span in scan::removals(&items, &emptied) {
        edits.remove(span);
    }
    if edits.is_empty() {
        return Ok(body.to_vec());
    }
    edits.apply(body).map_err(walk)
}

/// Take the host's mark off the string literal at `literal`, the first text of a message
/// of `role`, removing only the mark's own bytes.
fn unmark(body: &[u8], role: &str, literal: &Span, edits: &mut Edits) {
    if let Some(mark) = body
        .get(literal.clone())
        .and_then(|literal| prompt_text::marked_literal(role, literal))
    {
        edits.remove(literal.start + mark.start..literal.start + mark.end);
    }
}

/// The start of the system text Claude Code 2.1.318 sends once tools were added through
/// MCP's `list_changed`: the added tools follow, by Claude Code's names, one per line, then
/// a blank line and the rest of the text. Measured on 2.1.318, in a request sent after
/// Claude Code listed the module's MCP tools again.
const TOOLS_ADDED: &str = "The following tools just became available and are ready to use:\n";

/// Rename the tools a system text at the string literal `literal` lists as added
/// ([`TOOLS_ADDED`]): each listed line that is exactly a Claude Code name of one of the
/// module's MCP tools ([`tool_names::model_name`]) becomes the name the model sees, and
/// every other byte stays. A system text that names such a tool by its Claude Code name in
/// any other shape is left as it is, and logged.
fn rename_added(body: &[u8], literal: &Span, edits: &mut Edits) {
    let header = encoded(TOOLS_ADDED);
    // The literal's opening quote and the header, without the header's closing quote.
    let header = &header[..header.len() - 1];
    let Some(raw) = body.get(literal.clone()) else {
        return;
    };
    if !raw.starts_with(header) {
        if scan::string(body, literal)
            .is_some_and(|text| text.contains(&tool_names::claude_name("")))
        {
            tracing::warn!(target: "claude_code", shape = "TOOLS_ADDED",
                "a system text names a plan tool by Claude Code's name, but not in the shape known to list added tools; it goes to the model unchanged");
        }
        return;
    }
    // Each line runs to the next escape (the `\n` that ends it) or the closing quote; a
    // tool name holds neither. The list ends at a blank line.
    let mut at = literal.start + header.len();
    loop {
        let Some(length) = body
            .get(at..literal.end)
            .and_then(|rest| rest.iter().position(|byte| matches!(byte, b'\\' | b'"')))
        else {
            return;
        };
        let end = at + length;
        if end == at {
            return;
        }
        // A line with an escape in it isn't a tool name: the list is left from there.
        let newline = body.get(end..end + 2) == Some(b"\\n");
        if !newline && body.get(end) != Some(&b'"') {
            return;
        }
        if let Some(model) = std::str::from_utf8(&body[at..end])
            .ok()
            .and_then(tool_names::model_name)
        {
            edits.replace(at..end, model.as_bytes().to_vec());
        }
        if !newline {
            return;
        }
        at = end + 2;
    }
}

/// The span and value of the `name` member of the object at `item`, if it has a string
/// name.
fn named(body: &[u8], item: &Span) -> Result<Option<(Span, String)>, Malformed> {
    if !scan::is_object(body, item) {
        return Ok(None);
    }
    let fields = scan::object(body, item)?;
    Ok(scan::member(&fields, "name")
        .and_then(|name| scan::string(body, &name.value).map(|text| (name.value.clone(), text))))
}

/// Rename the object's `name` member to the model's name when it names a plan tool.
fn rename(body: &[u8], fields: &[scan::Member], edits: &mut Edits) {
    if let Some(name) = scan::member(fields, "name") {
        if let Some(claude) = scan::string(body, &name.value) {
            if let Some(model) = tool_names::model_name(&claude) {
                edits.replace(name.value.clone(), encoded(model));
            }
        }
    }
}

/// A name as a JSON string literal.
pub(super) fn encoded(name: &str) -> Vec<u8> {
    serde_json::to_vec(name).expect("a string always encodes")
}

#[cfg(test)]
mod tests {
    use super::to_model_names;
    use serde_json::{json, Value};
    use std::collections::BTreeSet;

    fn renamed(body: &str) -> String {
        String::from_utf8(to_model_names(body.as_bytes()).unwrap().body).unwrap()
    }

    #[test]
    fn tool_choice_and_history_are_renamed_and_other_names_kept() {
        let body = r#"{"tools":[{"name":"mcp__thalamus__echo"},{"name":"web_search","type":"web_search_20250305"}],
 "tool_choice": {"type": "tool", "name": "mcp__thalamus__echo"},
 "messages":[{"role":"assistant","content":[{"name":"mcp__thalamus__echo","type":"tool_use","id":"t","input":{"name":"mcp__thalamus__x"}},
   {"type":"text","text":"mcp__thalamus__echo"},{"type":"server_tool_use","name":"mcp__thalamus__y"}]}]}"#;
        let expected = r#"{"tools":[{"name":"echo"},{"name":"web_search","type":"web_search_20250305"}],
 "tool_choice": {"type": "tool", "name": "echo"},
 "messages":[{"role":"assistant","content":[{"name":"echo","type":"tool_use","id":"t","input":{"name":"mcp__thalamus__x"}},
   {"type":"text","text":"mcp__thalamus__echo"},{"type":"server_tool_use","name":"mcp__thalamus__y"}]}]}"#;
        assert_eq!(renamed(body), expected);
        let request = to_model_names(body.as_bytes()).unwrap();
        assert_eq!(request.offered.into_iter().collect::<Vec<_>>(), ["echo"]);
    }

    #[test]
    fn the_placeholder_goes_wherever_it_stands() {
        let placeholder = r#"{"name":"DeferredToolPlaceholder","defer_loading":true}"#;
        let echo = r#"{"name":"mcp__thalamus__echo"}"#;
        for (tools, expected) in [
            (format!("[{placeholder},{echo}]"), r#"[{"name":"echo"}]"#),
            (format!("[{echo}, {placeholder}]"), r#"[{"name":"echo"}]"#),
            (format!("[ {placeholder} ]"), "[  ]"),
        ] {
            let out = renamed(&format!(r#"{{"tools":{tools},"messages":[]}}"#));
            assert_eq!(out, format!(r#"{{"tools":{expected},"messages":[]}}"#));
            serde_json::from_str::<Value>(&out).unwrap();
        }
    }

    #[test]
    fn two_tools_reaching_the_model_under_one_name_are_refused() {
        let body = json!({"tools":[{"name":"mcp__thalamus__Read"},{"name":"Read"}],"messages":[]});
        let error = to_model_names(body.to_string().as_bytes()).unwrap_err();
        assert!(error.contains("\"Read\""), "{error}");
    }

    #[test]
    fn a_name_written_with_escapes_is_still_renamed() {
        let out = renamed(r#"{"tools":[{"name":"mcp__thalamus__\u0065cho"}]}"#);
        assert_eq!(out, r#"{"tools":[{"name":"echo"}]}"#);
    }

    /// After a re-list adds tools, Claude Code names them by its own names twice: in each
    /// `tool_addition` block's reference, and in the system text listing them. Both reach
    /// the model by the names its tool list carries; every other byte is as written,
    /// another server's tool and a name after the list included.
    #[test]
    fn the_tools_a_relist_added_reach_the_model_by_their_own_names() {
        let body = r#"{"tools":[{"name":"mcp__thalamus__echo"},{"name":"mcp__thalamus__shout","defer_loading":true}],
 "messages":[{"role":"user","content":"go"},
  {"role":"system","content":[{"type":"text","text":"The following tools just became available and are ready to use:\nmcp__thalamus__shout\nmcp__other__x\nmcp__thalamus__whisper\n\n<total_tokens>15000000 tokens left</total_tokens> mcp__thalamus__shout"},
   {"type":"tool_addition","tool":{"type":"tool_reference","name":"mcp__thalamus__shout"},"cache_control":{"type":"ephemeral"}}]},
  {"role":"system","content":[{"type":"text","text":"The following tools just became available and are ready to use:\nmcp__thalamus__whisper"}]}]}"#;
        let expected = r#"{"tools":[{"name":"echo"},{"name":"shout","defer_loading":true}],
 "messages":[{"role":"user","content":"go"},
  {"role":"system","content":[{"type":"text","text":"The following tools just became available and are ready to use:\nshout\nmcp__other__x\nwhisper\n\n<total_tokens>15000000 tokens left</total_tokens> mcp__thalamus__shout"},
   {"type":"tool_addition","tool":{"type":"tool_reference","name":"shout"},"cache_control":{"type":"ephemeral"}}]},
  {"role":"system","content":[{"type":"text","text":"The following tools just became available and are ready to use:\nwhisper"}]}]}"#;
        assert_eq!(renamed(body), expected);
        serde_json::from_str::<Value>(expected).unwrap();
    }

    /// Only the measured shape is renamed: a system text listing tools some other way, the
    /// same text in a user message, a listed line with an escape in it, and a reference
    /// that isn't a tool reference all go to the model as written.
    #[test]
    fn text_in_another_shape_keeps_claude_codes_names() {
        let body = r#"{"tools":[],"messages":[
  {"role":"system","content":[{"type":"text","text":"Tools added: mcp__thalamus__shout"}]},
  {"role":"user","content":[{"type":"text","text":"The following tools just became available and are ready to use:\nmcp__thalamus__shout"}]},
  {"role":"system","content":[{"type":"text","text":"The following tools just became available and are ready to use:\nmcp__thalamus__sh\u006fut\nmcp__thalamus__echo"}]},
  {"role":"system","content":[{"type":"tool_addition","tool":{"type":"other","name":"mcp__thalamus__shout"}}]}]}"#;
        assert_eq!(renamed(body), body);
    }

    /// The host's mark comes off each message's first text where it stands (written as
    /// itself or escaped): at the start of a user message's text, and right after Claude
    /// Code's steer wrapper. A later text block, a tool result, the model's own text and a
    /// system message's leading mark keep it, and every other byte is as Claude Code wrote
    /// it. The session-file reader restores the same messages the same way, so what the
    /// model is sent and what readers are served agree.
    #[test]
    fn the_mark_comes_off_each_messages_first_text_and_nowhere_else() {
        use crate::claude_code::stream::prompt_text::restore_message;
        let m = "\u{E000}";
        let w = r"The user sent a new message while you were working:\n";
        let body = format!(
            r#"{{"tools":[],"messages":[
 {{"role":"user","content":"{m}/clear"}},
 {{"role":"system","content":[{{"type":"text","text":"{m}/kept"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"{m}/kept"}}]}},
 {{"role":"user","content":[{{"type":"tool_result","tool_use_id":"t","content":[{{"type":"text","text":"{m}/kept"}}]}},
   {{"type":"text", "text" : "{m}{m}/once", "cache_control":{{"type":"ephemeral"}}}},{{"type":"text","text":"{m}/kept"}}]}},
 {{"role":"user","content":[{{"type":"text","text":"\uE000/escaped \u00e9"}}]}},
 {{"role":"system","content":[{{"type":"text","text":"{w}{m}/steer\n\nThis is how"}}]}},
 {{"role":"user","content":[{{"type":"tool_result","tool_use_id":"t","content":"r"}},{{"type":"text","text":"{w}\ue000/steer"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"{w}{m}/kept"}}]}},
 {{"role":"user","content":"x{w}{m}/kept"}},
 {{"role":"user","content":"a /clear later"}}]}}"#
        );
        let expected = format!(
            r#"{{"tools":[],"messages":[
 {{"role":"user","content":"/clear"}},
 {{"role":"system","content":[{{"type":"text","text":"{m}/kept"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"{m}/kept"}}]}},
 {{"role":"user","content":[{{"type":"tool_result","tool_use_id":"t","content":[{{"type":"text","text":"{m}/kept"}}]}},
   {{"type":"text", "text" : "{m}/once", "cache_control":{{"type":"ephemeral"}}}},{{"type":"text","text":"{m}/kept"}}]}},
 {{"role":"user","content":[{{"type":"text","text":"/escaped \u00e9"}}]}},
 {{"role":"system","content":[{{"type":"text","text":"{w}/steer\n\nThis is how"}}]}},
 {{"role":"user","content":[{{"type":"tool_result","tool_use_id":"t","content":"r"}},{{"type":"text","text":"{w}/steer"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"{w}{m}/kept"}}]}},
 {{"role":"user","content":"x{w}{m}/kept"}},
 {{"role":"user","content":"a /clear later"}}]}}"#
        );
        assert_eq!(renamed(&body), expected);
        let mut read: Value = serde_json::from_str(&body).unwrap();
        for message in read["messages"].as_array_mut().unwrap() {
            restore_message(message);
        }
        assert_eq!(read, serde_json::from_str::<Value>(&expected).unwrap());
    }

    /// Claude Code's image notes come out of a request by the session's rule, changing
    /// only their own bytes: the first and third forms go with their separator, a shrunk
    /// image's note keeps its size sentence, and the cache marker on the last note moves
    /// to the block now last. The person's own identical text, a note naming another
    /// folder, a note with no image before it and every other message stay as written. The
    /// session-file reader takes the same notes out of the same messages.
    #[test]
    fn image_notes_come_out_as_the_session_file_reader_takes_them_out() {
        use super::strip_image_notes;
        use crate::claude_code::journal::image_note::Notes;
        let folder = "/data/claude-code/sessions/s";
        let saved = |n: u32| format!("{folder}/tmp/claude-999/-p/s/images/{n}.png");
        let image = r#"{"type":"image","source":{"type":"base64","media_type":"image/png","data":"iVBORw0KGgo="}}"#;
        let plain = format!("[Image: source: {}]", saved(1));
        let shrunk = format!("[Image: source: {}, original 4032x3024, displayed at 1568x1176. Multiply coordinates by 2.57 to map to original image.]", saved(2));
        let sizeless = format!("[Image source: {}]", saved(3));
        let elsewhere = "[Image: source: /data/claude-code/sessions/other/tmp/images/1.png]";
        let body = format!(
            r#"{{"tools":[],"messages":[
 {{"role":"user","content":[{{"type":"text","text":"{plain}"}},{image},{{"type":"text","text":"{plain}"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"Seen."}}]}},
 {{"role":"user","content":[{{"type":"text","text":"{elsewhere}"}}]}},
 {{"role":"assistant","content":[{image},{{"type":"text","text":"{plain}"}}]}},
 {{"role":"user","content":[{image},{{"type":"text","text":"{elsewhere}"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"Seen."}}]}},
 {{"role":"user","content":[{{"type":"text","text":"Look."}},{image},{image},{image},{{"type":"text","text":"{plain}"}},{{"type":"text","text":"{shrunk}"}},{{"cache_control":{{"type":"ephemeral"}},"text":"{sizeless}","type":"text"}}]}}]}}"#
        );
        let kept = "[Image: original 4032x3024, displayed at 1568x1176. Multiply coordinates by 2.57 to map to original image.]";
        let expected = format!(
            r#"{{"tools":[],"messages":[
 {{"role":"user","content":[{{"type":"text","text":"{plain}"}},{image}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"Seen."}}]}},
 {{"role":"user","content":[{{"type":"text","text":"{elsewhere}"}}]}},
 {{"role":"assistant","content":[{image},{{"type":"text","text":"{plain}"}}]}},
 {{"role":"user","content":[{image},{{"type":"text","text":"{elsewhere}"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"Seen."}}]}},
 {{"role":"user","content":[{{"type":"text","text":"Look."}},{image},{image},{image},{{"type":"text","text":"{kept}","cache_control":{{"type":"ephemeral"}}}}]}}]}}"#
        );
        let notes = Notes::new(std::path::Path::new(folder));
        let sent = String::from_utf8(strip_image_notes(body.as_bytes(), &notes).unwrap()).unwrap();
        assert_eq!(sent, expected);
        // The reader takes out the same notes.
        let mut read: Value = serde_json::from_str(&body).unwrap();
        for message in read["messages"].as_array_mut().unwrap() {
            notes.strip_message(message);
        }
        assert_eq!(read, serde_json::from_str::<Value>(&expected).unwrap());
        // A session whose rule names another folder sends every byte as written.
        let other = Notes::new(std::path::Path::new("/data/claude-code/sessions/t"));
        assert_eq!(
            strip_image_notes(body.as_bytes(), &other).unwrap(),
            body.as_bytes()
        );
    }

    /// The turn after a held continuation, as a real Claude Code 2.1.318 sends it: the
    /// continuation and the interrupt marker merged in front of the person's prompt go,
    /// separators and all, and so does nothing else: not a real stop's marker, not a
    /// continuation Claude Code sends on its own. The reader takes out the same blocks.
    #[test]
    fn held_continuations_come_out_as_the_session_file_reader_takes_them_out() {
        use super::strip_held_continuations;
        use crate::claude_code::journal::held_continuation::{self, CONTINUATION};
        let body = format!(
            r#"{{"tools":[],"messages":[
 {{"role":"user","content":"bounded response"}},
 {{"role":"assistant","content":[{{"type":"text","text":"one two three"}}]}},
 {{"role":"user","content":[{{"type":"text","text":"{CONTINUATION}\n"}},{{"type":"text","text":"[Request interrupted by user]\n"}},{{"cache_control":{{"type":"ephemeral"}},"text":"and next?","type":"text"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"Sure."}}]}},
 {{"role":"user","content":[{{"type":"text","text":"[Request interrupted by user]\n"}},{{"type":"text","text":"go on"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"Cut"}}]}},
 {{"role":"user","content":[{{"type":"text","text":"{CONTINUATION}"}}]}}]}}"#
        );
        let expected = format!(
            r#"{{"tools":[],"messages":[
 {{"role":"user","content":"bounded response"}},
 {{"role":"assistant","content":[{{"type":"text","text":"one two three"}}]}},
 {{"role":"user","content":[{{"cache_control":{{"type":"ephemeral"}},"text":"and next?","type":"text"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"Sure."}}]}},
 {{"role":"user","content":[{{"type":"text","text":"[Request interrupted by user]\n"}},{{"type":"text","text":"go on"}}]}},
 {{"role":"assistant","content":[{{"type":"text","text":"Cut"}}]}},
 {{"role":"user","content":[{{"type":"text","text":"{CONTINUATION}"}}]}}]}}"#
        );
        let sent = String::from_utf8(strip_held_continuations(body.as_bytes()).unwrap()).unwrap();
        assert_eq!(sent, expected);
        let mut read: Value = serde_json::from_str(&body).unwrap();
        for message in read["messages"].as_array_mut().unwrap() {
            held_continuation::strip_message(message);
        }
        assert_eq!(read, serde_json::from_str::<Value>(&expected).unwrap());
    }

    #[test]
    fn counted_submit_interrupt_is_removed_without_reserializing_other_bytes() {
        use super::{strip_submit_interrupts, submit_interrupt_candidates};
        let before = br#"{ "tools": [], "messages":[
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"ordinary","content":"kept"},{"type":"text","text":"[Request interrupted by user]"}]},
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"counted","content":"ok"},{"type":"text","text":"[Request interrupted by user]\n"},{"type":"text","text":"keep", "cache_control":{"type":"ephemeral"}}]},
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"counted","content":"ok"},{"type":"text","text":"[Request interrupted by user]","cache_control":{"type":"ephemeral"}}]}] }"#;
        let after = br#"{ "tools": [], "messages":[
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"ordinary","content":"kept"},{"type":"text","text":"[Request interrupted by user]"}]},
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"counted","content":"ok"},{"type":"text","text":"keep", "cache_control":{"type":"ephemeral"}}]},
            {"role":"user","content":[{"type":"tool_result","tool_use_id":"counted","content":"ok","cache_control":{"type":"ephemeral"}}]}] }"#;
        let value = serde_json::from_slice(before).unwrap();
        assert_eq!(
            submit_interrupt_candidates(&value),
            ["ordinary", "counted", "counted"]
        );
        assert_eq!(
            strip_submit_interrupts(before.to_vec(), &Default::default()).unwrap(),
            before
        );
        assert_eq!(
            strip_submit_interrupts(before.to_vec(), &["counted".into()].into()).unwrap(),
            after
        );
    }

    /// On a session whose rule takes notes out of tool results, the note Claude Code
    /// writes inside a tool's result after its image goes from the request, separators and
    /// all, as the reader takes it out; a rule for user messages alone sends it as written.
    #[test]
    fn notes_in_tool_results_come_out_as_the_session_file_reader_takes_them_out() {
        use super::strip_image_notes;
        use crate::claude_code::journal::image_note::Notes;
        let folder = "/data/claude-code/sessions/s";
        let note = format!("[Image: source: {folder}/tmp/claude-999/-p/s/images/1.png]");
        let image = r#"{"type":"image","source":{"type":"base64","media_type":"image/png","data":"iVBORw0KGgo="}}"#;
        let body = format!(
            r#"{{"tools":[],"messages":[{{"role":"user","content":[{{"type":"tool_result","tool_use_id":"toolu_1","content":[{{"type":"text","text":"before-media"}},{image},{{"type":"text","text":"{note}"}},{{"type":"text","text":"after-media"}}]}},{{"type":"text","text":"go on"}}]}}]}}"#
        );
        let expected = format!(
            r#"{{"tools":[],"messages":[{{"role":"user","content":[{{"type":"tool_result","tool_use_id":"toolu_1","content":[{{"type":"text","text":"before-media"}},{image},{{"type":"text","text":"after-media"}}]}},{{"type":"text","text":"go on"}}]}}]}}"#
        );
        let notes = Notes::new(std::path::Path::new(folder)).in_tool_results();
        let sent = String::from_utf8(strip_image_notes(body.as_bytes(), &notes).unwrap()).unwrap();
        assert_eq!(sent, expected);
        let mut read: Value = serde_json::from_str(&body).unwrap();
        notes.strip_message(&mut read["messages"][0]);
        assert_eq!(read, serde_json::from_str::<Value>(&expected).unwrap());
        let user_only = Notes::new(std::path::Path::new(folder));
        assert_eq!(
            strip_image_notes(body.as_bytes(), &user_only).unwrap(),
            body.as_bytes()
        );
    }

    #[test]
    fn the_floor_takes_out_only_the_signed_blocks_it_retires() {
        use super::strip_signed;
        let body = r#"{"model":"claude-fable-5-2","messages":[{"role":"user","content":"go"},
 {"role":"assistant","content":[{"type":"thinking","thinking":"old","signature":"SIG_OLD"}, {"type":"text","text":"done"}]},
 {"role":"assistant","content":[{"type":"redacted_thinking","data":"RED_OLD"},{"type":"thinking","thinking":"only","signature":"SIG_ALONE"}]},
 {"role":"user","content":[{"type":"text","text":"more"}]},
 {"role":"assistant","content":[{"type":"thinking","thinking":"new","signature":"SIG_NEW"},{"type":"tool_use","id":"t","name":"echo","input":{}}]}]}"#;
        let retired = ["SIG_OLD", "RED_OLD", "SIG_ALONE"]
            .map(str::to_owned)
            .into();
        let expected = r#"{"model":"claude-fable-5-2","messages":[{"role":"user","content":"go"},
 {"role":"assistant","content":[{"type":"text","text":"done"}]},
 {"role":"user","content":[{"type":"text","text":"more"}]},
 {"role":"assistant","content":[{"type":"thinking","thinking":"new","signature":"SIG_NEW"},{"type":"tool_use","id":"t","name":"echo","input":{}}]}]}"#;
        let out = strip_signed(body.as_bytes(), &retired).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), expected);
        serde_json::from_str::<Value>(expected).unwrap();
        // Nothing retired, or nothing the request carries: the bytes are as written.
        assert_eq!(
            strip_signed(body.as_bytes(), &Default::default()).unwrap(),
            body.as_bytes()
        );
        let other = ["SIG_ELSEWHERE"].map(str::to_owned).into();
        assert_eq!(
            strip_signed(body.as_bytes(), &other).unwrap(),
            body.as_bytes()
        );
    }

    // The request Claude Code 2.1.332 sent after a restart cut its turn and it resumed with
    // `CLAUDE_CODE_RESUME_INTERRUPTED_TURN=1`, and the request the restart cut, as the real
    // binary sent them (`real_claude_code_resumes_a_cut_step_under_the_same_run`).
    #[test]
    fn a_resumed_request_is_the_request_the_restart_cut() {
        use super::{resume_candidates, strip_resume_continuations};
        let head = r#"{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"go"}]},{"role":"assistant","content":[{"type":"text","text":"ok"}]},"#;
        let cut = format!(
            r#"{head}{{"role":"user","content":[{{"type":"text","text":"resume this Claude step","cache_control":{{"type":"ephemeral"}}}}]}}]}}"#
        );
        let resumed = format!(
            r#"{head}{{"role":"user","content":[{{"type":"text","text":"resume this Claude step\n"}},{{"type":"text","text":"Continue from where you left off.","cache_control":{{"type":"ephemeral"}}}}]}}]}}"#
        );
        let found = resume_candidates(resumed.as_bytes()).unwrap();
        assert_eq!(
            found.iter().map(|c| (c.at, c.last)).collect::<Vec<_>>(),
            [(2, true)]
        );
        let merged = BTreeSet::from([2]);
        let out = strip_resume_continuations(resumed.as_bytes(), &merged).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), cut);
        // Claude Code sets the effort in a message behind it.
        let with_effort = |body: &str| {
            let open = body.strip_suffix("]}").unwrap();
            format!(
                r#"{open},{{"role":"system","content":[],"output_config":{{"effort":"xhigh"}}}}]}}"#
            )
        };
        let found = resume_candidates(with_effort(&resumed).as_bytes()).unwrap();
        assert_eq!(
            found.iter().map(|c| (c.at, c.last)).collect::<Vec<_>>(),
            [(2, true)]
        );
        let out = strip_resume_continuations(with_effort(&resumed).as_bytes(), &merged).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), with_effort(&cut));
        // A candidate the host doesn't prove merged keeps every byte.
        assert_eq!(
            strip_resume_continuations(resumed.as_bytes(), &BTreeSet::new()).unwrap(),
            resumed.as_bytes()
        );
        // A request without the merge has no candidate and is sent as written.
        assert!(resume_candidates(cut.as_bytes()).unwrap().is_empty());
        assert_eq!(
            strip_resume_continuations(cut.as_bytes(), &merged).unwrap(),
            cut.as_bytes()
        );
        // After tool results only the block goes, and its marker moves to the last result.
        let results = format!(
            r#"{head}{{"role":"user","content":[{{"type":"tool_result","tool_use_id":"t","content":"r"}},{{"type":"text","text":"Continue from where you left off.","cache_control":{{"type":"ephemeral"}}}}]}}]}}"#
        );
        let expected = format!(
            r#"{head}{{"role":"user","content":[{{"type":"tool_result","tool_use_id":"t","content":"r","cache_control":{{"type":"ephemeral"}}}}]}}]}}"#
        );
        let out = strip_resume_continuations(results.as_bytes(), &merged).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), expected);
    }

    // A person's message can carry the continuation's words after another block. Only the
    // message the host proves merged loses them; the hash names the message as Claude Code
    // sent it, cache markers aside.
    #[test]
    fn only_a_proven_merge_loses_the_continuation() {
        use super::{resume_candidates, strip_resume_continuations};
        use crate::claude_code::journal::message_hash;
        let person = r#"{"role":"user","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"AA=="}},{"type":"text","text":"Continue from where you left off."}]}"#;
        let merge = r#"{"role":"user","content":[{"type":"text","text":"step\n"},{"type":"text","text":"Continue from where you left off."}]}"#;
        let body =
            format!(r#"{{"messages":[{person},{{"role":"assistant","content":"a"}},{merge}]}}"#);
        let found = resume_candidates(body.as_bytes()).unwrap();
        let summary: Vec<_> = found.iter().map(|c| (c.at, c.last)).collect();
        assert_eq!(summary, [(0, false), (2, true)]);
        assert_eq!(
            found[0].hash,
            message_hash(&serde_json::from_str(person).unwrap())
        );
        assert_eq!(
            found[1].hash,
            message_hash(&serde_json::from_str(merge).unwrap())
        );
        let out = strip_resume_continuations(body.as_bytes(), &BTreeSet::from([2])).unwrap();
        let expected = format!(
            r#"{{"messages":[{person},{{"role":"assistant","content":"a"}},{{"role":"user","content":[{{"type":"text","text":"step"}}]}}]}}"#
        );
        assert_eq!(String::from_utf8(out).unwrap(), expected);
    }
}
