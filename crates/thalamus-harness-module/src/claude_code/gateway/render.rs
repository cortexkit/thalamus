//! The request the model sees, rendered from the plan last applied (llm-runner
//! `session_change`, `plan_notes`).
//!
//! Claude Code sends the plan's system text as exactly one block of each main-thread
//! request's `system` array, byte for byte (the rendering's first real test proves it on
//! 2.1.318). Which text that is, is Claude Code's own record: a fresh launch sends what it
//! was given in `--system-prompt-file` and records it in the session file's prompt
//! snapshot, and a `--resume` relaunch sends the snapshot's text, whatever its own file
//! says (`crate::claude_code::journal::PROMPT_SNAPSHOT`). The text the session's plan
//! holds can change while the session lives, so each request is rendered here from the
//! plan last applied:
//! - the one `system` block whose text equals the text Claude Code sends for the session
//!   (the plan-text block) carries the plan's system text instead; every other block
//!   stays as Claude Code sent it, in its order, with its cache markers;
//! - each plan note follows the user message it names, by the message's entry id (Claude
//!   Code's content hash of the message, `crate::claude_code::journal`). Where Claude Code
//!   already put a `role: system` message right after that message (its per-turn control
//!   message, `{"role":"system","content":[],"output_config":{..}}`), the note's texts
//!   are added to that message's content, its other members kept, so the request still
//!   holds one system message there. Elsewhere the note is a system message of its own,
//!   except where another user message follows (the provider takes a system message only
//!   before an assistant message or at the end): there its texts end the content of the
//!   message it follows;
//! - each send delivered with a tool result (llm-runner `delivery_order`) is rendered on
//!   the result of the call it rode, found by the answer holding the call and the call's
//!   `tool_use` id: a `tool_result` send's text is appended to that result as the
//!   llm-runner contract's shared `rides` helper appends it, the bytes OpenCode 2 and Pi
//!   send; a `turn_system` send (a turn note) is placed as a plan note is, right after the
//!   message holding the result. A note that couldn't stand there (the provider takes a
//!   system message only before an assistant message or at the end) is appended to the
//!   result instead, so the request still meets the provider's rules.
//!
//! A request with no plan-text block, or more than one, can't be rendered: which block
//! holds the plan's words can't be told, so it is never forwarded. A session whose plan
//! names no system text is launched with an empty system prompt, for which Claude Code
//! sends no block at all: its request goes out only when its `system` array is exactly
//! Claude Code's own two fixed lines (its billing header, then its SDK line), and a plan
//! text applied since is added after them.
//!
//! Every byte the rendering doesn't change is copied as Claude Code wrote it, so the
//! provider's prompt cache sees the same prefix from request to request: the plan text,
//! the notes and the sends come from the runner's records, which a module restart doesn't
//! change.

use super::request::encoded;
use super::scan::{self, Edits, Malformed, Span};
use crate::claude_code::journal::entry_hash;
use serde_json::Value;
use std::collections::HashMap;

/// The reason a run ends with when one of its requests was held because it had no
/// plan-text block, or more than one.
pub const PLAN_TEXT_MISSING: &str = "plan_text_missing";

/// A plan note as a request lists it: the user message it follows, by entry id, and its
/// texts in order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Note {
    /// History ID for the view renderer and for reporting a missing note.
    pub after: String,
    /// Only the raw request renderer counts repeats anew after compaction.
    /// A note from before the marker cannot follow a later identical prompt.
    pub request_after: Option<String>,
    pub texts: Vec<String>,
}

/// A send delivered with a tool result, as a request lists it: the call whose result
/// carried it, by the provider message id of the answer holding the call and the call's
/// `tool_use` id, the send's text, and whether it goes out as a turn note (a system
/// message after the result) rather than appended to the result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResultSend {
    pub mid: String,
    pub tool_use: String,
    pub text: String,
    pub note: bool,
}

impl ResultSend {
    /// The call's key, `<answer id>/<tool_use id>`.
    pub fn call_key(&self) -> String {
        format!("{}/{}", self.mid, self.tool_use)
    }
}

/// What a request is rendered from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rendering {
    /// The text Claude Code sends for the session's plan: the plan-text block is the one
    /// `system` block whose text equals it.
    pub plan_text: String,
    /// Where `plan_text` was read from, as a refusal names it: the session file's prompt
    /// snapshot, or the launch's `--system-prompt-file` before Claude Code wrote one.
    pub plan_text_from: &'static str,
    /// The version of the program the session's process runs, when the host knows it: the
    /// request's billing line may name that one also when this build's list doesn't.
    pub claude_version: Option<std::sync::Arc<str>>,
    /// The system text of the plan last applied, which the plan-text block carries.
    pub system: String,
    /// Definitions of the plan in effect. Membership and deferred-loading flags still
    /// come from Claude Code; a kept tool's saved definition is replaced by the plan's.
    pub tools: Vec<Value>,
    /// The plan notes the request lists, oldest first.
    pub notes: Vec<Note>,
    /// The sends the request carries on its calls' results, in the order they landed.
    pub sends: Vec<ResultSend>,
    /// The provider message id of each of the request's messages the host could tell, by
    /// position. Read only where a send's `tool_use` id stands in more than one answer of
    /// the request, to tell which of them holds its call.
    pub answers: Vec<Option<String>>,
    /// The output cap the session's runs are held to (`generation.max_output_tokens`), which
    /// the request's `max_tokens` carries in place of Claude Code's own; `None` leaves it
    /// as Claude Code wrote it.
    pub max_tokens: Option<u64>,
    /// The plan generation `system` and `tools` belong to, when the host knows it: the
    /// module notes the request as handed over under it when the gateway forwards it.
    pub generation: Option<u64>,
    /// The run's model keeps the provider's prompt cache across effort changes (the
    /// catalog fact `capability.effort_change_cache`, which the runner froze when the run
    /// started; llm-runner §9.3.6). The request-level effort then stays where the
    /// request's first control message puts it ([`pin_effort`]).
    pub effort_keeps_cache: bool,
    /// The serving model's frozen limits, used only by the gateway's media check
    /// (`media`). This metadata never goes in the provider request body.
    pub(crate) media_limits: Option<Box<Value>>,
    /// The cache lifetime the run's frozen policy asks for (llm-runner `cache_policy`,
    /// §9.3.5), which every cache marker of the request carries ([`apply_cache_ttl`]).
    /// `None` leaves Claude Code's own markers.
    pub cache_ttl: Option<cortexkit_role_llm_runner::cache::Ttl>,
    /// The account the request goes out on (its `account_id`), set by the gateway once it
    /// has chosen one, before a compacted session's step: the step rides `account_change`
    /// when it differs from the previous request's. `None` from the host's plan.
    pub account: Option<String>,
}

/// A rendered request.
#[derive(Debug)]
pub(super) struct Rendered {
    pub body: Vec<u8>,
    /// The `after` of every note whose message the request doesn't carry: those notes
    /// were left out.
    pub missing: Vec<String>,
    /// The call key of every send whose call's result the request doesn't carry, or
    /// can't tell apart: those sends were left out.
    pub unplaced: Vec<String>,
    /// The thinking budget the request was written with and the one it is sent with,
    /// when the session's output cap made it lower ([`fitted_budget`]).
    pub thinking_budget: Option<(u64, u64)>,
}

/// The least thinking budget a lowered one is given: OpenCode 2.2.3's `anthropic-messages`
/// adapter's floor, which is the API's own minimum.
const THINKING_BUDGET_FLOOR: u64 = 1024;

/// The thinking budget a request with `max_tokens` is sent with, its own being `budget`:
/// the rule OpenCode 2.2.3 applies to every request it sends to Anthropic's Messages API
/// (its bundled `AnthropicMessages.fromRequest`). A budget of at most half the output
/// limit stays; a larger one becomes half the limit, but never less than
/// [`THINKING_BUDGET_FLOOR`]. Anthropic refuses a budget that isn't below `max_tokens`, so
/// a cap at or below the floor still leaves such a request refused, as on OpenCode 2.
pub(super) fn fitted_budget(budget: u64, max_tokens: u64) -> u64 {
    if budget.saturating_mul(2) <= max_tokens {
        budget
    } else {
        THINKING_BUDGET_FLOOR.max(max_tokens / 2)
    }
}

/// Why a request can't be rendered.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Unrendered {
    /// The request has no plan-text block, or more than one; the text says which.
    PlanText(String),
    /// The body couldn't be walked.
    Malformed(String),
}

/// Render `body`, the request as the model would otherwise see it (plan tools renamed),
/// from `rendering`. `sent` is the request as Claude Code sent it: the entry ids of its
/// messages are the content hashes of those, before any renaming. Both hold the same
/// messages in the same order.
pub(super) fn render(
    body: &[u8],
    sent: &Value,
    rendering: &Rendering,
) -> Result<Rendered, Unrendered> {
    let walk = |Malformed(at)| {
        Unrendered::Malformed(format!("the request body could not be walked at byte {at}"))
    };
    let top = scan::object(body, &scan::root(body).map_err(walk)?).map_err(walk)?;
    let mut edits = Edits::default();

    let block = plan_text_block(body, &top, rendering).map_err(|error| match error {
        Located::Malformed(at) => walk(at),
        Located::Not(why) => Unrendered::PlanText(why),
    })?;
    match block {
        PlanBlock::Text(block) => {
            if rendering.system != rendering.plan_text {
                edits.replace(block, encoded(&rendering.system));
            }
        }
        PlanBlock::Absent(last) => {
            if !rendering.system.is_empty() {
                let mut added = b",".to_vec();
                added.extend(text_block(&rendering.system));
                edits.replace(last.end..last.end, added);
            }
        }
    }
    if rendering.effort_keeps_cache {
        pin_effort(body, &top, &mut edits).map_err(walk)?;
    }
    let thinking_budget = rendering
        .max_tokens
        .map(|cap| output_cap(body, &top, &mut edits, cap))
        .transpose()
        .map_err(walk)?
        .flatten();

    let mut missing = Vec::new();
    let mut unplaced = Vec::new();
    if !rendering.notes.is_empty() || !rendering.sends.is_empty() {
        let messages = scan::member(&top, "messages")
            .filter(|m| scan::is_array(body, &m.value))
            .map(|m| scan::array(body, &m.value))
            .transpose()
            .map_err(walk)?
            .unwrap_or_default();
        let listed: &[Value] = sent["messages"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        // The system messages to place, by the position of the message each follows: the
        // plan notes first, then the turn notes, each in the order listed.
        let mut placed: Vec<(usize, Vec<&str>)> = Vec::new();
        if !rendering.notes.is_empty() {
            let ids = entry_ids(sent);
            for note in &rendering.notes {
                let found = ids
                    .iter()
                    .position(|(id, role)| {
                        Some(id) == note.request_after.as_ref() && role == "user"
                    })
                    .filter(|at| *at < messages.len());
                match found {
                    Some(at) => follow(&mut placed, at, note.texts.iter().map(String::as_str)),
                    None if !missing.contains(&note.after) => missing.push(note.after.clone()),
                    None => {}
                }
            }
        }
        // The texts appended to each result, by the message and the block holding it, in
        // the order the sends landed.
        let mut appended: Vec<((usize, usize), Vec<&str>)> = Vec::new();
        for send in &rendering.sends {
            let Some((at, block)) =
                result_of(listed, &rendering.answers, send).filter(|(at, _)| *at < messages.len())
            else {
                unplaced.push(send.call_key());
                continue;
            };
            if send.note && may_precede(listed, at) {
                follow(&mut placed, at, [send.text.as_str()]);
                continue;
            }
            match appended.iter_mut().find(|(spot, _)| *spot == (at, block)) {
                Some((_, texts)) => texts.push(&send.text),
                None => appended.push(((at, block), vec![&send.text])),
            }
        }
        for (at, texts) in placed {
            if texts.is_empty() {
                continue;
            }
            let blocks: Vec<Vec<u8>> = texts.iter().map(|text| text_block(text)).collect();
            // A system message may stand only before an answer or at the end. Where the
            // message a plan note follows is followed by another user message, the note's
            // texts end that message's own content instead.
            if !may_precede(listed, at) {
                join(body, &messages[at], &blocks, &mut edits).map_err(walk)?;
                continue;
            }
            match messages
                .get(at + 1)
                .filter(|next| role_of(body, next).as_deref() == Some("system"))
            {
                Some(control) => join(body, control, &blocks, &mut edits).map_err(walk)?,
                None => {
                    let mut message = br#"{"role":"system","content":["#.to_vec();
                    message.extend(blocks.join(&b","[..]));
                    message.extend_from_slice(b"]}");
                    let mut inserted = b",".to_vec();
                    inserted.extend(message);
                    let end = messages[at].end;
                    edits.replace(end..end, inserted);
                }
            }
        }
        for ((at, block), texts) in appended {
            append_to_result(body, &messages[at], block, &texts, &mut edits).map_err(walk)?;
        }
    }

    let body = edits.apply(body).map_err(walk)?;
    let body = super::render_tool_definitions(
        &body,
        &rendering.tools,
        &super::tool_definitions::offered_plan_names(sent),
    )
    .map_err(Unrendered::Malformed)?;
    let body = match rendering.cache_ttl {
        Some(ttl) => apply_cache_ttl(&body, ttl).map_err(walk)?.unwrap_or(body),
        None => body,
    };
    Ok(Rendered {
        body,
        missing,
        unplaced,
        thinking_budget,
    })
}

fn output_cap(
    body: &[u8],
    top: &[scan::Member],
    edits: &mut Edits,
    max_tokens: u64,
) -> Result<Option<(u64, u64)>, Malformed> {
    let cap = max_tokens.to_string().into_bytes();
    match scan::member(top, "max_tokens") {
        Some(member) if body[member.value.clone()] == cap[..] => {}
        Some(member) => edits.replace(member.value.clone(), cap),
        // A request without `max_tokens` gets the cap as its last member.
        None => {
            let close = scan::root(body)?.end - 1;
            let mut member = if top.is_empty() {
                Vec::new()
            } else {
                b",".to_vec()
            };
            member.extend_from_slice(b"\"max_tokens\":");
            member.extend(cap);
            edits.replace(close..close, member);
        }
    }
    // Thinking with a fixed budget must fit under the cap, or Anthropic refuses it.
    if let Some(thinking) = scan::member(top, "thinking") {
        let written: Value =
            serde_json::from_slice(&body[thinking.value.clone()]).unwrap_or(Value::Null);
        if let (Some("enabled"), Some(budget)) =
            (written["type"].as_str(), written["budget_tokens"].as_u64())
        {
            let fitted = fitted_budget(budget, max_tokens);
            let members = scan::object(body, &thinking.value)?;
            if let Some(member) =
                scan::member(&members, "budget_tokens").filter(|_| fitted != budget)
            {
                edits.replace(member.value.clone(), fitted.to_string().into_bytes());
                return Ok(Some((budget, fitted)));
            }
        }
    }
    Ok(None)
}

/// Apply the cap resolved after rendering, keeping the rest of the request byte-for-byte.
pub(super) fn set_output_cap(body: &[u8], max_tokens: u64) -> Result<Capped, Malformed> {
    let top = scan::object(body, &scan::root(body)?)?;
    let mut edits = Edits::default();
    let thinking = output_cap(body, &top, &mut edits, max_tokens)?;
    Ok(Capped {
        body: edits.apply(body)?,
        thinking,
    })
}

/// Put `temperature` in the request, in place of Claude Code's own. `None` when the request
/// lets its model think: Anthropic then takes no temperature.
pub(super) fn set_temperature(body: &[u8], temperature: f64) -> Result<Option<Vec<u8>>, Malformed> {
    let top = scan::object(body, &scan::root(body)?)?;
    if let Some(thinking) = scan::member(&top, "thinking") {
        let written: Value =
            serde_json::from_slice(&body[thinking.value.clone()]).unwrap_or(Value::Null);
        if !matches!(written["type"].as_str(), None | Some("disabled")) {
            return Ok(None);
        }
    }
    let value = Value::from(temperature).to_string().into_bytes();
    let mut edits = Edits::default();
    match scan::member(&top, "temperature") {
        Some(member) => edits.replace(member.value.clone(), value),
        None => {
            let close = scan::root(body)?.end - 1;
            let mut member = if top.is_empty() {
                Vec::new()
            } else {
                b",".to_vec()
            };
            member.extend_from_slice(b"\"temperature\":");
            member.extend(value);
            edits.replace(close..close, member);
        }
    }
    Ok(Some(edits.apply(body)?))
}

pub(super) struct Capped {
    pub body: Vec<u8>,
    pub thinking: Option<(u64, u64)>,
}

/// Add `texts` to the system message placed after the message at position `at`.
pub(super) fn follow<'a>(
    placed: &mut Vec<(usize, Vec<&'a str>)>,
    at: usize,
    texts: impl IntoIterator<Item = &'a str>,
) {
    match placed.iter_mut().find(|(after, _)| *after == at) {
        Some((_, listed)) => listed.extend(texts),
        None => placed.push((at, texts.into_iter().collect())),
    }
}

/// Where the result of `send`'s call stands among the request's messages `listed`: the
/// position of the message holding it and of its `tool_result` block in that message's
/// content. The call is the `tool_use` block with the send's id in an answer of the
/// request; where more than one answer holds that id, the one `answers` names with the
/// send's answer id. Its result is in the message straight after it, as the provider
/// requires. `None` when the request doesn't carry the call and its result, or when the
/// answer holding the call can't be told.
fn result_of(
    listed: &[Value],
    answers: &[Option<String>],
    send: &ResultSend,
) -> Option<(usize, usize)> {
    let holding = holding(listed, &send.tool_use);
    let answer = |at: &usize| answers.get(*at).and_then(Option::as_deref);
    let call = match holding.as_slice() {
        // An answer the host told as another one doesn't hold this send's call.
        [one] if answer(one).is_none_or(|id| id == send.mid) => *one,
        [_] => return None,
        _ => {
            let named: Vec<usize> = holding
                .into_iter()
                .filter(|at| answer(at) == Some(send.mid.as_str()))
                .collect();
            match named.as_slice() {
                [one] => *one,
                _ => return None,
            }
        }
    };
    let next = listed.get(call + 1).filter(|next| next["role"] == "user")?;
    let block = blocks(next).iter().position(|block| {
        block["type"] == "tool_result" && block["tool_use_id"] == send.tool_use.as_str()
    })?;
    Some((call + 1, block))
}

/// A message's content blocks; none when its content is a string.
fn blocks(message: &Value) -> &[Value] {
    message["content"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
}

/// Whether a system message placed right after the message at position `at` would stand
/// where the provider takes one: before an assistant message, or at the end. A system
/// message already standing right after `at` is the one it would join.
fn may_precede(listed: &[Value], at: usize) -> bool {
    let mut next = at + 1;
    if listed
        .get(next)
        .is_some_and(|message| message["role"] == "system")
    {
        next += 1;
    }
    listed
        .get(next)
        .is_none_or(|message| message["role"] == "assistant")
}

/// Append `texts` to the `tool_result` block at position `block` of the message at
/// `message`, as the llm-runner contract's shared `rides` helper appends rides to a
/// result's content (`rides::append_to_content`): two line breaks and each text, added
/// to the result's last item when that is text, else as a text item of its own after
/// it; a result given as a string is one text item, and a result with no content an
/// empty list. Every byte already there stays.
fn append_to_result(
    body: &[u8],
    message: &Span,
    block: usize,
    texts: &[&str],
    edits: &mut Edits,
) -> Result<(), Malformed> {
    let fields = scan::object(body, message)?;
    let content = scan::member(&fields, "content").ok_or(Malformed(message.start))?;
    let items = scan::array(body, &content.value)?;
    let result = items.get(block).ok_or(Malformed(content.value.start))?;
    append_to_block(body, result, texts, edits)
}

/// Append `texts` to the `tool_result` block at `result`, by the rule
/// [`append_to_result`] follows.
pub(super) fn append_to_block(
    body: &[u8],
    result: &Span,
    texts: &[&str],
    edits: &mut Edits,
) -> Result<(), Malformed> {
    use cortexkit_role_llm_runner::rides::{append, Ride};
    let rides: Vec<Ride> = texts
        .iter()
        .map(|text| Ride::new("", "", "", *text))
        .collect();
    let literal = encoded(&append("", &rides));
    // The suffix's bytes inside a string literal: its quotes left off.
    let inner = &literal[1..literal.len() - 1];
    let text_item = || {
        let mut item = br#"{"type":"text","text":""#.to_vec();
        item.extend_from_slice(inner);
        item.extend_from_slice(b"\"}");
        item
    };
    let result_fields = scan::object(body, result)?;
    let Some(output) = scan::member(&result_fields, "content") else {
        let mut added = br#","content":["#.to_vec();
        added.extend(text_item());
        added.push(b']');
        let close = result.end - 1;
        edits.replace(close..close, added);
        return Ok(());
    };
    if scan::string(body, &output.value).is_some() {
        let close = output.value.end - 1;
        edits.replace(close..close, inner.to_vec());
        return Ok(());
    }
    let parts = scan::array(body, &output.value)?;
    let last_text = parts
        .last()
        .filter(|last| scan::is_object(body, last))
        .map(|last| scan::object(body, last))
        .transpose()?
        .filter(|last| {
            scan::member(last, "type")
                .and_then(|kind| scan::string(body, &kind.value))
                .as_deref()
                == Some("text")
        })
        .and_then(|last| {
            scan::member(&last, "text")
                .filter(|text| scan::string(body, &text.value).is_some())
                .map(|text| text.value.clone())
        });
    match last_text {
        Some(text) => {
            let close = text.end - 1;
            edits.replace(close..close, inner.to_vec());
        }
        None => {
            let mut added = if parts.is_empty() {
                Vec::new()
            } else {
                b",".to_vec()
            };
            added.extend(text_item());
            let at = parts.last().map_or(output.value.start + 1, |last| last.end);
            edits.replace(at..at, added);
        }
    }
    Ok(())
}

enum Located {
    Malformed(Malformed),
    Not(String),
}

/// Where the plan's system text goes in a request.
enum PlanBlock {
    /// The string literal of the plan-text block's text, which the plan's text replaces.
    Text(Span),
    /// The request sends no plan text (the session's plan names none): its `system` array
    /// holds only Claude Code's own fixed lines, and the plan's text, when it has one by
    /// now, is added as a block after the last of them, this span.
    Absent(Span),
}

/// The billing line's prefix, followed by the accepted version and a request-variable
/// alphanumeric suffix separated from that version by a dot.
const BILLING_HEADER_HEAD: &str = "x-anthropic-billing-header: cc_version=";

/// What the billing header line ends with after its build tag.
const BILLING_HEADER_TAIL: &str = "; cc_entrypoint=sdk-cli;";

/// The line Claude Code sends after its billing header in a session started with
/// `--system-prompt-file`, before the file's text.
const SDK_LINE: &str = "You are a Claude agent, built on Anthropic's Claude Agent SDK.";

/// Whether `text` is the billing line of a Claude Code version the module starts: its
/// fixed head, that version, a build tag of letters and digits, and its fixed tail. The
/// version is one this build knows (`process::SUPPORTED_VERSIONS`) or `launched`, the one
/// the session's process was started as. A line naming any other is a shape this gateway
/// doesn't know.
fn billing_header(text: &str, launched: Option<&str>) -> bool {
    let Some(rest) = text.strip_prefix(BILLING_HEADER_HEAD) else {
        return false;
    };
    crate::claude_code::process::SUPPORTED_VERSIONS
        .iter()
        .copied()
        .chain(launched)
        .any(|version| {
            rest.strip_prefix(version)
                .and_then(|rest| rest.strip_prefix('.'))
                .and_then(|rest| rest.strip_suffix(BILLING_HEADER_TAIL))
                .is_some_and(|tag| {
                    !tag.is_empty() && tag.bytes().all(|b| b.is_ascii_alphanumeric())
                })
        })
}

/// Where the plan's system text goes in a request whose plan text is empty: after the
/// last block, when the request's `system` array is exactly Claude Code's two fixed
/// lines (its billing header, then its SDK line) and nothing else. Claude Code launched
/// with an empty system prompt sends no block for it, so no block can be the plan-text
/// block; any other system text is refused, since whose words it holds can't be told.
fn absent_plan_text(
    body: &[u8],
    system: &scan::Member,
    rendering: &Rendering,
) -> Result<PlanBlock, Located> {
    let refused = || {
        Located::Not(format!(
            "the plan text of {} is empty, and the request's system text is not only Claude Code's own fixed lines",
            rendering.plan_text_from
        ))
    };
    if !scan::is_array(body, &system.value) {
        return Err(refused());
    }
    let items = scan::array(body, &system.value).map_err(Located::Malformed)?;
    let mut texts = Vec::new();
    for item in &items {
        if !scan::is_object(body, item) {
            return Err(refused());
        }
        let fields = scan::object(body, item).map_err(Located::Malformed)?;
        let kind = scan::member(&fields, "type").and_then(|kind| scan::string(body, &kind.value));
        let text = scan::member(&fields, "text").and_then(|text| scan::string(body, &text.value));
        match (kind.as_deref(), text) {
            (Some("text"), Some(text)) => texts.push(text),
            _ => return Err(refused()),
        }
    }
    match (texts.as_slice(), items.last()) {
        ([header, sdk], Some(last))
            if billing_header(header, rendering.claude_version.as_deref()) && sdk == SDK_LINE =>
        {
            Ok(PlanBlock::Absent(last.clone()))
        }
        _ => Err(refused()),
    }
}

/// Where the plan's system text goes ([`PlanBlock`]): the one `system` block whose text
/// equals `rendering`'s plan text, or, when that text is empty, after Claude Code's own
/// fixed lines ([`absent_plan_text`]).
fn plan_text_block(
    body: &[u8],
    top: &[scan::Member],
    rendering: &Rendering,
) -> Result<PlanBlock, Located> {
    let launch = rendering.plan_text.as_str();
    let system = scan::member(top, "system")
        .ok_or_else(|| Located::Not("the request has no system text".to_owned()))?;
    if launch.is_empty() {
        return absent_plan_text(body, system, rendering);
    }
    let mut matching = Vec::new();
    if scan::is_array(body, &system.value) {
        for item in scan::array(body, &system.value).map_err(Located::Malformed)? {
            if !scan::is_object(body, &item) {
                continue;
            }
            let fields = scan::object(body, &item).map_err(Located::Malformed)?;
            if let Some(text) = scan::member(&fields, "text") {
                if scan::string(body, &text.value).as_deref() == Some(launch) {
                    matching.push(text.value.clone());
                }
            }
        }
    } else if scan::string(body, &system.value).as_deref() == Some(launch) {
        matching.push(system.value.clone());
    }
    match matching.len() {
        1 => Ok(PlanBlock::Text(matching.remove(0))),
        0 => Err(Located::Not(format!(
            "no system block of the request equals the plan text of {}",
            rendering.plan_text_from
        ))),
        count => Err(Located::Not(format!(
            "{count} system blocks of the request equal the plan text of {}",
            rendering.plan_text_from
        ))),
    }
}

/// Each message's entry id and role, in order: Claude Code's content hash of the
/// message, with `.<n>` for the n-th repeat of an identical earlier message, as the
/// session file's request journal names them. The first message after a compaction marker
/// is named without the marker and the records merged into it ([`entry_hash`]), so the
/// prompt it carries is named as the entry it is.
fn entry_ids(sent: &Value) -> Vec<(String, String)> {
    let mut seen: HashMap<String, usize> = HashMap::new();
    sent["messages"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
        .map(|message| {
            let hash = entry_hash(message);
            let repeats = seen.entry(hash.clone()).or_default();
            let id = if *repeats == 0 {
                hash
            } else {
                format!("{hash}.{repeats}")
            };
            *repeats += 1;
            (id, message["role"].as_str().unwrap_or_default().to_owned())
        })
        .collect()
}

/// The entry id of the request's first message: what it renders first after its system
/// text and tools, which the reconcile point compares from run to run.
pub fn first_entry(sent: &Value) -> Option<String> {
    entry_ids(sent).into_iter().next().map(|(id, _)| id)
}

/// The call whose result a request sends for the first time, as the request shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FreshResult {
    /// The position of the answer holding the call among the request's messages.
    pub answer: usize,
    /// The call's `tool_use` id, and the position of its block in the answer's content.
    pub tool_use: String,
    pub part: u32,
    /// The entry id of the user message holding the call's result, and the position of
    /// the result's block in that message's content.
    pub result: String,
    pub result_part: u32,
}

/// When `sent` ends with tool results (apart from any `role: system` message after
/// them), the call that carries the sends delivered with them: the answer's last call
/// whose result the request's last message holds. `None` for a request ending
/// otherwise: with a turn's prompt, or with the model's own message.
pub fn fresh_result(sent: &Value) -> Option<FreshResult> {
    let messages = sent["messages"].as_array()?;
    let at = messages
        .iter()
        .rposition(|message| message["role"] != "system")?;
    let (results, answer) = (&messages[at], messages.get(at.checked_sub(1)?)?);
    if results["role"] != "user" || answer["role"] != "assistant" {
        return None;
    }
    let answered = |id: &Value| {
        blocks(results).iter().position(|block| {
            block["type"] == "tool_result" && block["tool_use_id"] == *id && id.is_string()
        })
    };
    let (part, tool_use, result_part) = blocks(answer)
        .iter()
        .enumerate()
        .rev()
        .filter(|(_, block)| block["type"] == "tool_use")
        .find_map(|(part, block)| Some((part, block["id"].as_str()?, answered(&block["id"])?)))?;
    let result = entry_ids(sent).into_iter().nth(at).map(|(id, _)| id)?;
    Some(FreshResult {
        answer: at - 1,
        tool_use: tool_use.to_owned(),
        part: u32::try_from(part).ok()?,
        result,
        result_part: u32::try_from(result_part).ok()?,
    })
}

/// The positions of the answers in `sent` whose provider message id the rendering of
/// `sends` needs ([`Rendering::answers`]): those holding a call whose `tool_use` id
/// another answer of the request holds too.
pub fn answers_to_tell(sent: &Value, sends: &[ResultSend]) -> Vec<usize> {
    let listed: &[Value] = sent["messages"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let mut told = std::collections::BTreeSet::new();
    for send in sends {
        let holding = holding(listed, &send.tool_use);
        if holding.len() > 1 {
            told.extend(holding);
        }
    }
    told.into_iter().collect()
}

/// The positions of the answers among `listed` that make the call `tool_use`.
fn holding(listed: &[Value], tool_use: &str) -> Vec<usize> {
    listed
        .iter()
        .enumerate()
        .filter(|(_, message)| {
            message["role"] == "assistant"
                && blocks(message)
                    .iter()
                    .any(|block| block["type"] == "tool_use" && block["id"] == tool_use)
        })
        .map(|(at, _)| at)
        .collect()
}

/// The entry id of the message a turn's first request ends with: the user message
/// carrying the turn's prompt, the last message apart from any `role: system` message
/// after it. `None` when the request ends otherwise: with tool results (a later step of
/// a turn, a steer riding along with them), or with the model's own message.
pub fn turn_prompt(sent: &Value) -> Option<String> {
    let messages = sent["messages"].as_array()?;
    let at = messages
        .iter()
        .rposition(|message| message["role"] != "system")?;
    let message = &messages[at];
    if message["role"] != "user" {
        return None;
    }
    let starts_turn = match &message["content"] {
        Value::String(_) => true,
        Value::Array(blocks) => {
            blocks.iter().any(|block| block["type"] == "text")
                && !blocks.iter().any(|block| block["type"] == "tool_result")
        }
        _ => false,
    };
    if !starts_turn {
        return None;
    }
    entry_ids(sent).into_iter().nth(at).map(|(id, _)| id)
}

fn role_of(body: &[u8], message: &Span) -> Option<String> {
    if !scan::is_object(body, message) {
        return None;
    }
    let fields = scan::object(body, message).ok()?;
    scan::string(body, &scan::member(&fields, "role")?.value)
}

/// The thinking mode a request sends, from its top-level `thinking.type`. A request with
/// no `thinking` member, or with `disabled`, runs without thinking. Changing it is a
/// thinking-mode change, which loses the prompt cache on every model (llm-runner
/// §9.3.6), so the runner compares it between a session's requests.
pub(crate) fn thinking_mode(body: &[u8]) -> crate::runner::ThinkingMode {
    use crate::runner::ThinkingMode;
    let kind = scan::root(body)
        .and_then(|root| scan::object(body, &root))
        .ok()
        .and_then(|top| {
            let thinking = scan::member(&top, "thinking")?;
            let fields = scan::object(body, &thinking.value).ok()?;
            scan::string(body, &scan::member(&fields, "type")?.value)
        });
    match kind.as_deref() {
        Some("adaptive") => ThinkingMode::Adaptive,
        Some("enabled") => ThinkingMode::Enabled,
        _ => ThinkingMode::Disabled,
    }
}

/// The request `body` with every cache marker set to the lifetime `ttl` asks for, or
/// `None` when `ttl` keeps Claude Code's own markers.
///
/// Claude Code 2.1.330 writes `{"type":"ephemeral"}`, Anthropic's 5-minute default, on
/// system blocks, tool definitions and content blocks. `long` makes each one
/// `{"type":"ephemeral","ttl":"1h"}`. Every marker changes together, so the provider's rule
/// that 1-hour markers come before 5-minute ones can't break. The first request at 1 hour
/// reads the existing 5-minute entry and writes nothing again: only the entry at the
/// newest cache marker is new. `none` takes every marker out. `short` is the default, so
/// it keeps the markers as written. Markers are looked for where the provider takes them:
/// `system` blocks, `tools` entries and each message's content blocks.
pub(super) fn apply_cache_ttl(
    body: &[u8],
    ttl: cortexkit_role_llm_runner::cache::Ttl,
) -> Result<Option<Vec<u8>>, Malformed> {
    use cortexkit_role_llm_runner::cache::Ttl;
    let marker: Option<&[u8]> = match ttl {
        Ttl::Long => Some(br#"{"type":"ephemeral","ttl":"1h"}"#),
        Ttl::None => None,
        // `short` is Anthropic's default; a lifetime this build doesn't know keeps Claude
        // Code's own markers too.
        _ => return Ok(None),
    };
    let top = scan::object(body, &scan::root(body)?)?;
    let array = |name: &str| -> Result<Vec<Span>, Malformed> {
        match scan::member(&top, name).filter(|member| scan::is_array(body, &member.value)) {
            Some(member) => scan::array(body, &member.value),
            None => Ok(Vec::new()),
        }
    };
    let mut holders = array("system")?;
    holders.extend(array("tools")?);
    for message in array("messages")? {
        if !scan::is_object(body, &message) {
            continue;
        }
        let fields = scan::object(body, &message)?;
        if let Some(content) =
            scan::member(&fields, "content").filter(|content| scan::is_array(body, &content.value))
        {
            holders.extend(scan::array(body, &content.value)?);
        }
    }
    let mut edits = Edits::default();
    for holder in holders
        .iter()
        .filter(|holder| scan::is_object(body, holder))
    {
        let fields = scan::object(body, holder)?;
        let Some(at) = fields.iter().position(|field| field.key == "cache_control") else {
            continue;
        };
        match marker {
            Some(marker) => edits.replace(fields[at].value.clone(), marker.to_vec()),
            None => {
                for span in scan::member_removals(&fields, &[at]) {
                    edits.replace(span, Vec::new());
                }
            }
        }
    }
    edits.apply(body).map(Some)
}

/// The efforts the request's control messages name, in order. Claude Code puts a
/// `role: system` message whose `output_config.effort` names the run's effort right after
/// a run's prompt, on its session's first run and on every later run whose effort
/// differs from the one before, and keeps each where it stood in later requests. Empty
/// when the request has none, or its messages can't be walked.
pub(super) fn control_efforts(body: &[u8]) -> Vec<String> {
    let Some(top) = scan::root(body)
        .and_then(|root| scan::object(body, &root))
        .ok()
    else {
        return Vec::new();
    };
    let messages = scan::member(&top, "messages")
        .filter(|messages| scan::is_array(body, &messages.value))
        .and_then(|messages| scan::array(body, &messages.value).ok())
        .unwrap_or_default();
    messages
        .iter()
        .filter(|message| role_of(body, message).as_deref() == Some("system"))
        .filter_map(|message| {
            let fields = scan::object(body, message).ok()?;
            let config = scan::member(&fields, "output_config")?;
            let config = scan::object(body, &config.value).ok()?;
            scan::string(body, &scan::member(&config, "effort")?.value)
        })
        .collect()
}

/// Keep the request-level effort where the request's first control message puts it.
///
/// Claude Code also sets the request-level `output_config.effort` to each run's effort.
/// Anthropic's per-message effort documentation says a change of that member can
/// invalidate the cached prefix, while a change made by a control message keeps it. Every
/// run's effort is already stated by a control message, the first standing right after
/// the session's first prompt, so the request-level effort covers nothing the control
/// messages don't: pinning it to the first one changes no effort the model runs at. A
/// request with no control message, or none naming an effort, is left as Claude Code
/// wrote it.
fn pin_effort(body: &[u8], top: &[scan::Member], edits: &mut Edits) -> Result<(), Malformed> {
    let Some(first) = control_efforts(body).into_iter().next() else {
        return Ok(());
    };
    let Some(config) =
        scan::member(top, "output_config").filter(|config| scan::is_object(body, &config.value))
    else {
        return Ok(());
    };
    let members = scan::object(body, &config.value)?;
    if let Some(effort) = scan::member(&members, "effort") {
        if scan::string(body, &effort.value).as_deref() != Some(first.as_str()) {
            edits.replace(effort.value.clone(), encoded(&first));
        }
    }
    Ok(())
}

/// A text block holding `text`.
pub(super) fn text_block(text: &str) -> Vec<u8> {
    let mut block = br#"{"type":"text","text":"#.to_vec();
    block.extend(encoded(text));
    block.push(b'}');
    block
}

/// Add `blocks` to the content of the message at `message` (a system message the texts
/// join, or the user message a note ends), keeping its other members and its own content
/// first. A string content becomes the one text block it stands for, followed by the
/// blocks.
pub(super) fn join(
    body: &[u8],
    message: &Span,
    blocks: &[Vec<u8>],
    edits: &mut Edits,
) -> Result<(), Malformed> {
    let joined = blocks.join(&b","[..]);
    let fields = scan::object(body, message)?;
    let Some(content) = scan::member(&fields, "content") else {
        // No content member: one is added after the last member.
        let mut added = br#","content":["#.to_vec();
        added.extend(joined);
        added.push(b']');
        let close = message.end - 1;
        edits.replace(close..close, added);
        return Ok(());
    };
    let span = content.value.clone();
    if scan::is_array(body, &span) {
        let items = scan::array(body, &span)?;
        let mut added = if items.is_empty() {
            Vec::new()
        } else {
            b",".to_vec()
        };
        added.extend(joined);
        // Before the closing bracket, after the last item (or inside an empty array).
        let at = items.last().map_or(span.start + 1, |last| last.end);
        edits.replace(at..at, added);
        return Ok(());
    }
    let mut replaced = br#"[{"type":"text","text":"#.to_vec();
    replaced.extend_from_slice(&body[span.clone()]);
    replaced.extend_from_slice(b"},");
    replaced.extend(joined);
    replaced.push(b']');
    edits.replace(span, replaced);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const LAUNCH: &str = "The plan's text.\n";

    fn rendering(system: &str, notes: Vec<Note>) -> Rendering {
        Rendering {
            plan_text: LAUNCH.to_owned(),
            plan_text_from: "the test",
            claude_version: None,
            system: system.to_owned(),
            tools: Vec::new(),
            notes,
            sends: Vec::new(),
            answers: Vec::new(),
            max_tokens: None,
            generation: None,
            effort_keeps_cache: false,
            media_limits: None,
            cache_ttl: None,
            account: None,
        }
    }

    fn id(message: &Value) -> String {
        crate::claude_code::journal::message_hash(message)
    }

    fn rendered(body: &str, rendering: &Rendering) -> Result<(String, Vec<String>), Unrendered> {
        let sent: Value = serde_json::from_str(body).unwrap();
        render(body.as_bytes(), &sent, rendering).map(|rendered| {
            let text = String::from_utf8(rendered.body).unwrap();
            serde_json::from_str::<Value>(&text).expect("the rendering is JSON");
            (text, rendered.missing)
        })
    }

    /// A request whose plan text, tools and notes are what Claude Code already sends goes out
    /// byte for byte as it came: whitespace, key order and cache markers included.
    #[test]
    fn a_request_on_the_plan_it_was_launched_with_is_unchanged() {
        let body = format!(
            r#"{{"model":"m", "system":[{{"type":"text","text":"x-anthropic-billing-header: v"}},
 {{"type":"text","text":{},"cache_control":{{"type":"ephemeral"}}}}],
 "messages":[{{"role":"user","content":[{{"type":"text","text":"go","cache_control":{{"type":"ephemeral"}}}}]}},
  {{"role":"system","content":[],"output_config":{{"effort":"medium"}}}}],
 "tools": [{{"name":"echo", "description":"Echo.", "input_schema": {{"properties":{{}}, "type":"object"}}, "defer_loading":true}}]}}"#,
            serde_json::to_string(LAUNCH).unwrap()
        );
        let mut plan = rendering(LAUNCH, Vec::new());
        plan.tools = vec![json!({"name": "echo", "description": "Echo.",
            "input_schema": {"type": "object", "properties": {}}})];
        let (out, missing) = rendered(&body, &plan).unwrap();
        assert_eq!(out, body);
        assert!(missing.is_empty());
    }

    /// The plan-text block alone carries the plan's new text; the blocks around it, its
    /// cache marker and every other byte stay.
    #[test]
    fn the_plan_text_block_carries_the_applied_text_and_nothing_else_changes() {
        let body = format!(
            r#"{{"system":[{{"type":"text","text":"billing"}},{{"type":"text","text":{},"cache_control":{{"type":"ephemeral"}}}}],"messages":[{{"role":"user","content":"go"}}]}}"#,
            serde_json::to_string(LAUNCH).unwrap()
        );
        let (out, _) = rendered(&body, &rendering("New text \u{e9}\n", Vec::new())).unwrap();
        assert_eq!(
            out,
            r#"{"system":[{"type":"text","text":"billing"},{"type":"text","text":"New text é\n","cache_control":{"type":"ephemeral"}}],"messages":[{"role":"user","content":"go"}]}"#
        );
    }

    #[test]
    fn billing_header_accepts_only_supported_versions_and_unchanged_shape() {
        for version in crate::claude_code::process::SUPPORTED_VERSIONS {
            for suffix in ["126", "aB09", "0", "longerSuffix123"] {
                assert!(billing_header(
                    &format!("{BILLING_HEADER_HEAD}{version}.{suffix}{BILLING_HEADER_TAIL}"),
                    None
                ));
            }
        }
        let head = format!(
            "x-anthropic-billing-header: cc_version={}.",
            crate::claude_code::process::PINNED_VERSION
        );
        for suffix in ["", "a.b", "a-b", "a_b", "a b", "é", "126\n"] {
            assert!(!billing_header(
                &format!("{head}{suffix}{BILLING_HEADER_TAIL}"),
                None
            ));
        }
        for refused in [
            format!("{BILLING_HEADER_HEAD}2.1.329.126{BILLING_HEADER_TAIL}"),
            format!(" {head}126{BILLING_HEADER_TAIL}"),
            format!("{head}126{BILLING_HEADER_TAIL} "),
            format!("{head}126; cc_entrypoint=cli;"),
            format!("{head}126; cc_entrypoint=sdk-cli"),
            format!("{head}126"),
            head.replacen("cc_version=", "cc_version=v", 1) + "126" + BILLING_HEADER_TAIL,
            head.replacen("cc_version=", "cc_version=0", 1) + "126" + BILLING_HEADER_TAIL,
            head.trim_end_matches('.').to_owned() + "126" + BILLING_HEADER_TAIL,
        ] {
            assert!(!billing_header(&refused, None), "{refused}");
        }
    }

    /// A copy the person updated can be newer than this build's list. Its own version is
    /// taken then, and still no other.
    #[test]
    fn a_billing_line_may_name_the_version_the_process_was_started_as() {
        let line = format!("{BILLING_HEADER_HEAD}2.9.1.126{BILLING_HEADER_TAIL}");
        assert!(billing_header(&line, Some("2.9.1")));
        assert!(!billing_header(&line, None));
        assert!(!billing_header(&line, Some("2.9.2")));
    }

    #[test]
    fn billing_accepts_2_1_335_and_2_1_332() {
        for version in ["2.1.335", "2.1.332"] {
            assert!(billing_header(
                &format!(
                    "x-anthropic-billing-header: cc_version={version}.d6a; cc_entrypoint=sdk-cli;"
                ),
                None
            ));
        }
    }

    /// A session whose plan names no system text: Claude Code sends no block for it, only
    /// its own billing header and SDK line, and such a request goes out byte for byte; a
    /// plan applied since with a text of its own gets it as a block after those lines. A
    /// request whose system text holds anything else is refused: a block more, one
    /// changed, or a billing header of another build.
    #[test]
    fn a_plan_with_no_system_text_takes_only_claude_codes_own_lines() {
        let header = format!(
            "x-anthropic-billing-header: cc_version={}.126; cc_entrypoint=sdk-cli;",
            crate::claude_code::process::PINNED_VERSION
        );
        let body = |system: &[&str]| {
            let blocks: Vec<String> = system
                .iter()
                .map(|text| {
                    format!(
                        r#"{{"type":"text","text":{},"cache_control":{{"type":"ephemeral"}}}}"#,
                        serde_json::to_string(text).unwrap()
                    )
                })
                .collect();
            format!(
                r#"{{"model":"m","system":[{}],"messages":[{{"role":"user","content":"go"}}]}}"#,
                blocks.join(",")
            )
        };
        let plain = |system: &str| Rendering {
            plan_text: String::new(),
            ..rendering(system, Vec::new())
        };
        let own = body(&[&header, SDK_LINE]);
        let (out, _) = rendered(&own, &plain("")).unwrap();
        assert_eq!(out, own);
        let (out, _) = rendered(&own, &plain("Applied since.")).unwrap();
        let sent: Value = serde_json::from_str(&out).unwrap();
        assert_eq!(
            sent["system"],
            json!([
                {"type": "text", "text": header, "cache_control": {"type": "ephemeral"}},
                {"type": "text", "text": SDK_LINE, "cache_control": {"type": "ephemeral"}},
                {"type": "text", "text": "Applied since."},
            ])
        );
        for refused in [
            body(&[&header, SDK_LINE, "Someone's words."]),
            body(&[&header]),
            body(&[SDK_LINE]),
            body(&[&header, "You are a Claude agent."]),
            body(&[
                "x-anthropic-billing-header: cc_version=2.1.319.126; cc_entrypoint=sdk-cli;",
                SDK_LINE,
            ]),
            body(&[
                &format!(
                    "x-anthropic-billing-header: cc_version={}.; cc_entrypoint=sdk-cli;",
                    crate::claude_code::process::PINNED_VERSION
                ),
                SDK_LINE,
            ]),
            format!(
                r#"{{"system":{},"messages":[]}}"#,
                serde_json::to_string(SDK_LINE).unwrap()
            ),
        ] {
            assert!(
                matches!(rendered(&refused, &plain("")), Err(Unrendered::PlanText(_))),
                "{refused}"
            );
        }
    }

    /// A run's cache lifetime reaches every marker Claude Code wrote, on system blocks,
    /// tool definitions and content blocks: `long` makes each one an hour, `none` takes
    /// each one out, and `short` keeps the request as written. Nothing else changes.
    #[test]
    fn the_runs_cache_lifetime_reaches_every_marker() {
        use cortexkit_role_llm_runner::cache::Ttl;
        let body = |marker: &str| {
            format!(
                r#"{{"model":"m","system":[{{"type":"text","text":{}{marker}}}],"tools":[{{"name":"t","input_schema":{{}}{marker}}}],"messages":[{{"role":"user","content":[{{"type":"text","text":"one"{marker}}}]}},{{"role":"assistant","content":"a"}}]}}"#,
                serde_json::to_string(LAUNCH).unwrap()
            )
        };
        let written = body(r#","cache_control":{"type":"ephemeral"}"#);
        let at = |ttl| {
            let rendering = Rendering {
                cache_ttl: Some(ttl),
                account: None,
                ..rendering(LAUNCH, Vec::new())
            };
            rendered(&written, &rendering).unwrap().0
        };
        assert_eq!(
            at(Ttl::Long),
            body(r#","cache_control":{"type":"ephemeral","ttl":"1h"}"#)
        );
        assert_eq!(at(Ttl::None), body(""));
        assert_eq!(at(Ttl::Short), written);
    }

    /// On a model that keeps its cache across effort changes, the request-level effort is
    /// pinned to the first control message's, and only those bytes change: Claude Code's
    /// later control messages carry each run's own effort. Without the fact, or without a
    /// control message, the request goes out as written. The shape is what Claude Code
    /// 2.1.330 sent on a session's run at a new effort (the `effort_cache` real test).
    #[test]
    fn a_cache_keeping_model_keeps_the_request_level_effort() {
        let body = |top: &str, controls: bool| {
            let control = |effort: &str| {
                if controls {
                    format!(
                        r#",{{"role":"system","content":[],"output_config":{{"effort":"{effort}"}}}}"#
                    )
                } else {
                    String::new()
                }
            };
            format!(
                r#"{{"model":"m","system":[{{"type":"text","text":{}}}],"messages":[{{"role":"user","content":"one"}}{},{{"role":"assistant","content":"a"}},{{"role":"user","content":"two"}}{}],"thinking":{{"type":"adaptive"}},"output_config":{{"effort":"{top}"}}}}"#,
                serde_json::to_string(LAUNCH).unwrap(),
                control("medium"),
                control("high")
            )
        };
        let keeps = |keeps| Rendering {
            effort_keeps_cache: keeps,
            ..rendering(LAUNCH, Vec::new())
        };
        let (out, _) = rendered(&body("high", true), &keeps(true)).unwrap();
        assert_eq!(out, body("medium", true));
        let (out, _) = rendered(&body("high", true), &keeps(false)).unwrap();
        assert_eq!(out, body("high", true));
        let (out, _) = rendered(&body("high", false), &keeps(true)).unwrap();
        assert_eq!(out, body("high", false));
        assert_eq!(
            control_efforts(body("low", true).as_bytes()),
            ["medium", "high"]
        );
        // The thinking mode is read from the same request: adaptive here, and a request
        // without thinking runs disabled.
        assert_eq!(
            thinking_mode(body("low", true).as_bytes()),
            crate::runner::ThinkingMode::Adaptive
        );
        assert_eq!(
            thinking_mode(br#"{"model":"m","messages":[]}"#),
            crate::runner::ThinkingMode::Disabled
        );
    }

    /// A session's output cap replaces the `max_tokens` Claude Code wrote, and only those
    /// bytes; one equal to it changes nothing, and a request without the member gets it at
    /// its end. With no cap, `max_tokens` goes out as Claude Code wrote it.
    #[test]
    fn the_sessions_output_cap_is_the_requests_max_tokens() {
        let body = |max: &str| {
            format!(
                r#"{{"model":"m","max_tokens":{max},"system":[{{"type":"text","text":{}}}],"messages":[{{"role":"user","content":"go"}}]}}"#,
                serde_json::to_string(LAUNCH).unwrap()
            )
        };
        let capped = |cap| Rendering {
            max_tokens: cap,
            ..rendering(LAUNCH, Vec::new())
        };
        let (out, _) = rendered(&body("128000"), &capped(Some(300))).unwrap();
        assert_eq!(out, body("300"));
        let (out, _) = rendered(&body("300"), &capped(Some(300))).unwrap();
        assert_eq!(out, body("300"));
        let (out, _) = rendered(&body("128000"), &capped(None)).unwrap();
        assert_eq!(out, body("128000"));
        let without = format!(
            r#"{{"system":[{{"type":"text","text":{}}}],"messages":[]}}"#,
            serde_json::to_string(LAUNCH).unwrap()
        );
        let (out, _) = rendered(&without, &capped(Some(42))).unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&out).unwrap()["max_tokens"],
            json!(42)
        );
        assert!(out.starts_with(&without[..without.len() - 1]), "{out}");
    }

    /// Under an output cap, a fixed thinking budget follows OpenCode 2.2.3's rule for its
    /// Anthropic requests: one of at most half the cap goes out byte for byte as written; a
    /// larger one becomes half the cap, or 1024 when half the cap is less, and the request
    /// says what it was. Adaptive thinking, and any thinking without a cap, are left alone.
    #[test]
    fn an_output_cap_lowers_a_thinking_budget_it_cant_hold() {
        let body = |max: u64, thinking: &str| {
            format!(
                r#"{{"model":"m","max_tokens":{max},"thinking":{thinking},"system":[{{"type":"text","text":{}}}],"messages":[{{"role":"user","content":"go"}}]}}"#,
                serde_json::to_string(LAUNCH).unwrap()
            )
        };
        let enabled = |budget: u64| {
            format!(r#"{{"budget_tokens":{budget},"type":"enabled","display":"updates"}}"#)
        };
        let capped = |cap| Rendering {
            max_tokens: cap,
            ..rendering(LAUNCH, Vec::new())
        };
        let render_with = |written: &str, cap| {
            let sent: Value = serde_json::from_str(written).unwrap();
            let rendered = render(written.as_bytes(), &sent, &capped(cap)).unwrap();
            (
                String::from_utf8(rendered.body).unwrap(),
                rendered.thinking_budget,
            )
        };
        // A budget of at most half the cap stays as written.
        let written = body(32000, &enabled(31999));
        let (out, lowered) = render_with(&written, Some(64000));
        assert_eq!(out, body(64000, &enabled(31999)));
        assert_eq!(lowered, None);
        // A larger one becomes half the cap, though the cap is above it.
        let (out, lowered) = render_with(&written, Some(40000));
        assert_eq!(out, body(40000, &enabled(20000)));
        assert_eq!(lowered, Some((31999, 20000)));
        let (out, lowered) = render_with(&written, Some(3001));
        assert_eq!(out, body(3001, &enabled(1500)));
        assert_eq!(lowered, Some((31999, 1500)));
        // Half the cap below the floor gives the floor.
        let (out, lowered) = render_with(&written, Some(300));
        assert_eq!(out, body(300, &enabled(1024)));
        assert_eq!(lowered, Some((31999, 1024)));
        // A budget already at the floor stays.
        let (out, lowered) = render_with(&body(32000, &enabled(1024)), Some(300));
        assert_eq!(out, body(300, &enabled(1024)));
        assert_eq!(lowered, None);
        // Adaptive thinking has no budget to fit.
        let adaptive = r#"{"type":"adaptive","display":"updates"}"#;
        let (out, lowered) = render_with(&body(128000, adaptive), Some(300));
        assert_eq!(out, body(300, adaptive));
        assert_eq!(lowered, None);
        // With no cap the request keeps Claude Code's limit and budget.
        let (out, lowered) = render_with(&written, None);
        assert_eq!(out, written);
        assert_eq!(lowered, None);
        assert_eq!(fitted_budget(31999, 63998), 31999);
        assert_eq!(fitted_budget(31999, 63997), 31998);
    }

    /// No block equal to the launch's text, two of them, or no system text at all: the
    /// request can't be rendered, and the reason says which.
    #[test]
    fn a_request_without_exactly_one_plan_text_block_is_not_rendered() {
        let launch = serde_json::to_string(LAUNCH).unwrap();
        for (system, why) in [
            (
                r#"[{"type":"text","text":"other"}]"#.to_owned(),
                "no system block",
            ),
            (
                format!(r#"[{{"type":"text","text":{launch}}},{{"type":"text","text":{launch}}}]"#),
                "2 system blocks",
            ),
            // A block whose text differs only by a trailing line break is another text.
            (
                r#"[{"type":"text","text":"The plan's text."}]"#.to_owned(),
                "no system block",
            ),
        ] {
            let body =
                format!(r#"{{"system":{system},"messages":[{{"role":"user","content":"go"}}]}}"#);
            match rendered(&body, &rendering("new", Vec::new())) {
                Err(Unrendered::PlanText(reason)) => assert!(reason.contains(why), "{reason}"),
                other => panic!("{system}: {other:?}"),
            }
        }
        match rendered(
            r#"{"messages":[{"role":"user","content":"go"}]}"#,
            &rendering(LAUNCH, Vec::new()),
        ) {
            Err(Unrendered::PlanText(reason)) => assert!(reason.contains("no system text")),
            other => panic!("{other:?}"),
        }
    }

    /// A note for a message followed by Claude Code's control message joins that
    /// message: its texts go after the message's own content, its other members stay,
    /// and the request holds one system message there. Every other byte is unchanged.
    #[test]
    fn a_note_joins_the_control_message_that_follows_its_message() {
        let prompt = json!({"role":"user","content":[{"type":"text","text":"go","cache_control":{"type":"ephemeral"}}]});
        let body = format!(
            r#"{{"system":[{{"type":"text","text":{}}}],"messages":[{}, {{"role":"system","content":[],"output_config":{{"effort":"high"}}}}]}}"#,
            serde_json::to_string(LAUNCH).unwrap(),
            prompt
        );
        let note = Note {
            after: id(&prompt),
            request_after: Some(id(&prompt)),
            texts: vec!["The plan changed.".into(), "Tool x was removed.".into()],
        };
        let (out, missing) = rendered(&body, &rendering(LAUNCH, vec![note])).unwrap();
        assert!(missing.is_empty());
        let expected = body.replace(
            r#""content":[],"output_config""#,
            r#""content":[{"type":"text","text":"The plan changed."},{"type":"text","text":"Tool x was removed."}],"output_config""#,
        );
        assert_eq!(out, expected);
        super::super::outbound::check(out.as_bytes()).unwrap();
    }

    /// A control message whose content already holds a block, or a string, keeps it
    /// first; the note's texts follow it.
    #[test]
    fn a_note_follows_what_the_control_message_already_holds() {
        let prompt = json!({"role":"user","content":"go"});
        for (content, expected) in [
            (
                r#"[{"type":"text","text":"env"}]"#,
                r#"[{"type":"text","text":"env"},{"type":"text","text":"n"}]"#,
            ),
            (
                r#""env""#,
                r#"[{"type":"text","text":"env"},{"type":"text","text":"n"}]"#,
            ),
        ] {
            let body = format!(
                r#"{{"system":{},"messages":[{prompt},{{"role":"system","content":{content}}},{{"role":"assistant","content":"ok"}}]}}"#,
                serde_json::to_string(LAUNCH).unwrap()
            );
            let note = Note {
                after: id(&prompt),
                request_after: Some(id(&prompt)),
                texts: vec!["n".into()],
            };
            let (out, _) = rendered(&body, &rendering(LAUNCH, vec![note])).unwrap();
            assert_eq!(out, body.replace(content, expected), "{content}");
        }
    }

    /// A note on a user message that another user message follows can't be a system
    /// message of its own, which the provider refuses before a user message: its texts end
    /// the message it follows, and the request passes the outbound check.
    #[test]
    fn a_note_before_another_user_message_ends_its_message() {
        let first = json!({"role":"user","content":"first"});
        let second = json!({"role":"user","content":"second"});
        let answer = json!({"role":"assistant","content":[{"type":"text","text":"done"}]});
        let launch = serde_json::to_string(LAUNCH).unwrap();
        let body = format!(r#"{{"system":{launch},"messages":[{first},{second},{answer}]}}"#);
        let note = Note {
            after: id(&first),
            request_after: Some(id(&first)),
            texts: vec!["n".into()],
        };
        let (out, _) = rendered(&body, &rendering(LAUNCH, vec![note])).unwrap();
        // The message keeps its members as it was sent; the texts it ends with are written
        // as the renderer writes a text block.
        let ended = r#"{"content":[{"type":"text","text":"first"},{"type":"text","text":"n"}],"role":"user"}"#;
        assert_eq!(
            out,
            format!(r#"{{"system":{launch},"messages":[{ended},{second},{answer}]}}"#)
        );
        super::super::outbound::check(out.as_bytes()).unwrap();
    }

    /// With no system message after its message, a note is a system message of its own,
    /// placed right after it: last in the request, or before the run's next answer.
    #[test]
    fn a_note_without_a_control_message_is_its_own_system_message() {
        let first = json!({"role":"user","content":"first"});
        let answer = json!({"role":"assistant","content":[{"type":"text","text":"done"}]});
        let second = json!({"role":"user","content":"second"});
        let messages = [&first, &answer, &second];
        let list = |items: &[&Value]| {
            items
                .iter()
                .map(|m| m.to_string())
                .collect::<Vec<_>>()
                .join(",")
        };
        let launch = serde_json::to_string(LAUNCH).unwrap();
        let note = Note {
            after: id(&second),
            request_after: Some(id(&second)),
            texts: vec!["n1".into(), "n2".into()],
        };
        let body = format!(r#"{{"system":{launch},"messages":[{}]}}"#, list(&messages));
        let (out, _) = rendered(&body, &rendering(LAUNCH, vec![note.clone()])).unwrap();
        let system = r#"{"role":"system","content":[{"type":"text","text":"n1"},{"type":"text","text":"n2"}]}"#;
        assert_eq!(
            out,
            format!(
                r#"{{"system":{launch},"messages":[{},{system}]}}"#,
                list(&messages)
            )
        );
        super::super::outbound::check(out.as_bytes()).unwrap();
        // The run's next step: the note stays right after its message, before the answer.
        let later = json!({"role":"assistant","content":[{"type":"text","text":"next"}]});
        let body = format!(
            r#"{{"system":{launch},"messages":[{},{later}]}}"#,
            list(&messages)
        );
        let (out, _) = rendered(&body, &rendering(LAUNCH, vec![note])).unwrap();
        assert_eq!(
            out,
            format!(
                r#"{{"system":{launch},"messages":[{},{system},{later}]}}"#,
                list(&messages)
            )
        );
        super::super::outbound::check(out.as_bytes()).unwrap();
    }

    #[test]
    fn a_note_before_a_marker_cannot_follow_the_same_prompt_after_it() {
        let plain = json!({"role":"user","content":"same"});
        let body = json!({"system": LAUNCH, "messages": [plain]}).to_string();
        let notes = vec![
            Note {
                after: id(&plain),
                request_after: None,
                texts: vec!["earlier note".into()],
            },
            Note {
                after: format!("{}.1", id(&plain)),
                request_after: Some(id(&plain)),
                texts: vec!["later note".into()],
            },
        ];
        let (out, missing) = rendered(&body, &rendering(LAUNCH, notes)).unwrap();
        assert_eq!(missing, [id(&plain)]);
        assert!(!out.contains("earlier note"));
        assert!(out.contains("later note"));
    }

    /// A note names its message by entry id: the content hash Claude Code's journal
    /// gives it, cache markers aside, with `.<n>` for the n-th repeat of an identical
    /// earlier message. A note whose message the request doesn't carry is left out and
    /// reported.
    #[test]
    fn notes_find_their_message_by_entry_id() {
        let marked = json!({"role":"user","content":[{"type":"text","text":"same","cache_control":{"type":"ephemeral"}}]});
        let plain = json!({"role":"user","content":"same"});
        let answer = json!({"role":"assistant","content":[{"type":"text","text":"a"}]});
        let launch = serde_json::to_string(LAUNCH).unwrap();
        let body = format!(r#"{{"system":{launch},"messages":[{plain},{answer},{marked}]}}"#);
        assert_eq!(id(&plain), id(&marked), "cache markers aren't hashed");
        let notes = vec![
            Note {
                after: format!("{}.1", id(&plain)),
                request_after: Some(format!("{}.1", id(&plain))),
                texts: vec!["second".into()],
            },
            Note {
                after: "gone".into(),
                request_after: Some("gone".into()),
                texts: vec!["lost".into()],
            },
        ];
        let (out, missing) = rendered(&body, &rendering(LAUNCH, notes)).unwrap();
        assert_eq!(missing, ["gone"]);
        let system = r#"{"role":"system","content":[{"type":"text","text":"second"}]}"#;
        assert_eq!(
            out,
            format!(r#"{{"system":{launch},"messages":[{plain},{answer},{marked},{system}]}}"#)
        );
    }

    #[test]
    fn program_move_note_preserves_the_old_removal_request_bytes() {
        let launch = serde_json::to_string(LAUNCH).unwrap();
        let first = json!({"role":"user","content":"first"});
        let second = json!({"role":"user","content":"second"});
        let body = format!(r#"{{"system":{launch},"messages":[{first},{second}]}}"#);
        let plain = "Tool \"old\" is no longer available. Do not call it.";
        let moved = "Tool \"read\" is now available only inside code programs. Call it as tools.read from codemode, not directly.";
        let mut rendering = rendering(
            LAUNCH,
            vec![Note {
                after: id(&first),
                request_after: Some(id(&first)),
                texts: vec![plain.into()],
            }],
        );
        let (before, missing) = rendered(&body, &rendering).unwrap();
        assert!(missing.is_empty());
        // A system note cannot stand between two user messages, so the first note
        // follows the first prompt inside its content instead.
        let prior = r#"{"content":[{"type":"text","text":"first"},{"type":"text","text":"Tool \"old\" is no longer available. Do not call it."}],"role":"user"}"#;
        assert_eq!(
            before,
            format!(r#"{{"system":{launch},"messages":[{prior},{second}]}}"#)
        );

        rendering.notes.push(Note {
            after: id(&second),
            request_after: Some(id(&second)),
            texts: vec![moved.into()],
        });
        let (after, missing) = rendered(&body, &rendering).unwrap();
        assert!(missing.is_empty());
        let new = r#"{"role":"system","content":[{"type":"text","text":"Tool \"read\" is now available only inside code programs. Call it as tools.read from codemode, not directly."}]}"#;
        assert_eq!(
            after,
            format!(r#"{{"system":{launch},"messages":[{prior},{second},{new}]}}"#)
        );
        assert_eq!(
            rendered(&body, &rendering).unwrap().0.as_bytes(),
            after.as_bytes()
        );
    }

    /// A request whose answer `msg_a` called `toolu_1`, followed by that call's result
    /// whose `content` member is `content` (or none), and then `after`, more messages.
    fn tool_step(content: Option<&str>, after: &[&str]) -> String {
        let result = match content {
            Some(content) => {
                format!(r#"{{"type":"tool_result","tool_use_id":"toolu_1","content":{content}}}"#)
            }
            None => r#"{"type":"tool_result","tool_use_id":"toolu_1"}"#.to_owned(),
        };
        let mut messages = vec![
            r#"{"role":"user","content":"read it"}"#.to_owned(),
            r#"{"role":"assistant","content":[{"type":"text","text":"reading"},{"type":"tool_use","id":"toolu_1","name":"read","input":{}}]}"#.to_owned(),
            format!(r#"{{"role":"user","content":[{result}]}}"#),
        ];
        messages.extend(after.iter().map(|m| (*m).to_owned()));
        format!(
            r#"{{"system":{},"messages":[{}]}}"#,
            serde_json::to_string(LAUNCH).unwrap(),
            messages.join(",")
        )
    }

    fn sends(texts: &[&str], note: bool) -> Rendering {
        let mut rendering = rendering(LAUNCH, Vec::new());
        rendering.sends = texts
            .iter()
            .map(|text| ResultSend {
                mid: "msg_a".into(),
                tool_use: "toolu_1".into(),
                text: (*text).into(),
                note,
            })
            .collect();
        rendering
    }

    /// A content item of the shared ride vectors as an Anthropic content block: a text
    /// block for `{text}`, an image block for `{image}`, in the key order Claude Code
    /// writes them.
    fn block(item: &Value) -> String {
        match item["text"].as_str() {
            Some(text) => format!(
                r#"{{"type":"text","text":{}}}"#,
                serde_json::to_string(text).unwrap()
            ),
            None => format!(
                r#"{{"type":"image","source":{{"type":"base64","media_type":"image/png","data":{}}}}}"#,
                item["image"]
            ),
        }
    }

    /// A `tool_result` send's text reaches the model as the llm-runner contract's shared
    /// `rides` helper appends it, so with the bytes OpenCode 2 and Pi send (the conformance
    /// kit's `notices_append_bytes` case): on the helper's own vectors, for a result given
    /// as a string and as a content list, the request carries exactly the expected result,
    /// and every other byte as it came.
    #[test]
    fn a_ride_is_appended_to_its_result_as_the_shared_helper_appends_it() {
        let vectors: Value =
            serde_json::from_str(include_str!("../../neutral/vectors/rides.json")).unwrap();
        let texts = |case: &Value| -> Vec<String> {
            case["rides"]
                .as_array()
                .unwrap()
                .iter()
                .map(|text| text.as_str().unwrap().to_owned())
                .collect()
        };
        let mut cases: Vec<(String, String, String, Vec<String>)> = Vec::new();
        for case in vectors["strings"].as_array().unwrap() {
            cases.push((
                case["name"].to_string(),
                case["output"].to_string(),
                case["expected"].to_string(),
                texts(case),
            ));
        }
        for case in vectors["content"].as_array().unwrap() {
            let list = |items: &Value| {
                let blocks: Vec<String> = items.as_array().unwrap().iter().map(block).collect();
                format!("[{}]", blocks.join(","))
            };
            cases.push((
                case["name"].to_string(),
                list(&case["input"]),
                list(&case["expected"]),
                texts(case),
            ));
        }
        assert!(cases.len() >= 10, "the vectors were read");
        for (name, input, expected, rides) in cases {
            let rides: Vec<&str> = rides.iter().map(String::as_str).collect();
            let body = tool_step(Some(&input), &[]);
            let (out, _) = rendered(&body, &sends(&rides, false)).unwrap();
            assert_eq!(out, tool_step(Some(&expected), &[]), "{name}");
            super::super::outbound::check(out.as_bytes()).unwrap();
        }
        // A result with no content is an empty list: the text becomes its one item.
        let (out, _) = rendered(&tool_step(None, &[]), &sends(&["note"], false)).unwrap();
        assert_eq!(
            out,
            tool_step(Some(r#"[{"type":"text","text":"\n\nnote"}]"#), &[])
        );
    }

    /// Every later request renders a ride on the same result again, with the same bytes,
    /// whatever follows the result now; a ride whose call the request doesn't carry is
    /// left out and reported by its call key.
    #[test]
    fn a_ride_stays_on_its_result_in_later_requests() {
        let answer = r#"{"role":"assistant","content":[{"type":"text","text":"done"}]}"#;
        let content = r#"[{"type":"text","text":"output","cache_control":{"type":"ephemeral"}}]"#;
        let with =
            r#"[{"type":"text","text":"output\n\nnote","cache_control":{"type":"ephemeral"}}]"#;
        for after in [&[][..], &[answer][..]] {
            let (out, _) =
                rendered(&tool_step(Some(content), after), &sends(&["note"], false)).unwrap();
            assert_eq!(out, tool_step(Some(with), after));
        }
        let mut gone = sends(&["note"], false);
        gone.sends[0].tool_use = "toolu_9".into();
        let body = tool_step(Some(content), &[]);
        let sent: Value = serde_json::from_str(&body).unwrap();
        let out = render(body.as_bytes(), &sent, &gone).unwrap();
        assert_eq!(out.unplaced, ["msg_a/toolu_9"]);
        assert_eq!(String::from_utf8(out.body).unwrap(), body);
    }

    /// A turn note is a system message right after the message holding its call's
    /// result: last in the request that first sends the result, and before the next
    /// answer in every later one. It is never appended to the result.
    #[test]
    fn a_turn_note_follows_the_message_holding_its_result() {
        let content = r#""output""#;
        let system = r#"{"role":"system","content":[{"type":"text","text":"NOTE 1"}]}"#;
        let (out, _) = rendered(&tool_step(Some(content), &[]), &sends(&["NOTE 1"], true)).unwrap();
        assert_eq!(out, tool_step(Some(content), &[system]));
        super::super::outbound::check(out.as_bytes()).unwrap();
        let answer = r#"{"role":"assistant","content":[{"type":"text","text":"done"}]}"#;
        let (out, _) = rendered(
            &tool_step(Some(content), &[answer]),
            &sends(&["NOTE 1"], true),
        )
        .unwrap();
        assert_eq!(out, tool_step(Some(content), &[system, answer]));
        super::super::outbound::check(out.as_bytes()).unwrap();
    }

    /// Where a system message couldn't stand after the result's message (a user message
    /// follows it), a turn note is appended to its result after the rides landed before
    /// it, in landing order, and the request still meets the provider's rules.
    #[test]
    fn a_turn_note_that_cannot_stand_after_its_result_rides_it() {
        let more = r#"{"role":"user","content":"and more"}"#;
        let mut rendering = sends(&["ride", "NOTE"], false);
        rendering.sends[1].note = true;
        let (out, _) = rendered(&tool_step(Some(r#""output""#), &[more]), &rendering).unwrap();
        assert_eq!(out, tool_step(Some(r#""output\n\nride\n\nNOTE""#), &[more]));
        super::super::outbound::check(out.as_bytes()).unwrap();
    }

    /// A send finds its call by the call's `tool_use` id. Where two answers of the request
    /// made a call with that id, the answer the host told by its provider message id
    /// holds it; untold, the send is left out rather than put on the wrong result.
    #[test]
    fn a_send_finds_its_call_by_the_answer_holding_it() {
        let call = r#"{"role":"assistant","content":[{"type":"tool_use","id":"toolu_1","name":"read","input":{}}]}"#;
        let result = |text: &str| {
            format!(
                r#"{{"role":"user","content":[{{"type":"tool_result","tool_use_id":"toolu_1","content":"{text}"}}]}}"#
            )
        };
        let body = tool_step(Some(r#""first""#), &[call, &result("second")]);
        let sent: Value = serde_json::from_str(&body).unwrap();
        let rides = sends(&["note"], false);
        assert_eq!(answers_to_tell(&sent, &rides.sends), [1, 3]);
        let untold = render(body.as_bytes(), &sent, &rides).unwrap();
        assert_eq!(untold.unplaced, ["msg_a/toolu_1"]);
        assert_eq!(String::from_utf8(untold.body).unwrap(), body);
        let mut told = rides.clone();
        told.answers = vec![None, Some("msg_b".into()), None, Some("msg_a".into())];
        let (out, _) = rendered(&body, &told).unwrap();
        assert_eq!(
            out,
            tool_step(Some(r#""first""#), &[call, &result("second\\n\\nnote")])
        );
        told.answers = vec![None, Some("msg_a".into())];
        let (out, _) = rendered(&body, &told).unwrap();
        assert_eq!(
            out,
            tool_step(Some(r#""first\n\nnote""#), &[call, &result("second")])
        );
    }

    /// A request ending with tool results names the call its sends ride: the answer's
    /// last call answered there, its result's message by entry id and the result's
    /// position. A request ending with a prompt or with the model's own message names none.
    #[test]
    fn a_fresh_result_is_the_last_answered_call_of_the_request() {
        let results = json!({"role":"user","content":[
            {"type":"tool_result","tool_use_id":"toolu_1","content":"one"},
            {"type":"tool_result","tool_use_id":"toolu_2","content":"two"}]});
        let sent = json!({"messages": [
            {"role":"user","content":"go"},
            {"role":"assistant","content":[
                {"type":"tool_use","id":"toolu_1","name":"a","input":{}},
                {"type":"text","text":"and"},
                {"type":"tool_use","id":"toolu_2","name":"b","input":{}}]},
            results.clone(),
        ]});
        assert_eq!(
            fresh_result(&sent),
            Some(FreshResult {
                answer: 1,
                tool_use: "toolu_2".into(),
                part: 2,
                result: id(&results),
                result_part: 1,
            })
        );
        let mut prompt = sent.clone();
        prompt["messages"]
            .as_array_mut()
            .unwrap()
            .push(json!({"role":"assistant","content":"ok"}));
        assert_eq!(fresh_result(&prompt), None);
        prompt["messages"]
            .as_array_mut()
            .unwrap()
            .push(json!({"role":"user","content":"next"}));
        assert_eq!(fresh_result(&prompt), None);
    }

    /// The first message Claude Code sends after a compaction marker merges the marker and
    /// the command's records in front of the next prompt. The prompt it carries is named
    /// as the session's history names it, without them: the run's prompt and the request's
    /// first entry are that prompt's entry, so the run's start is found in the session file.
    #[test]
    fn the_prompt_merged_after_a_marker_is_named_as_its_entry() {
        use crate::claude_code::journal::marker;
        let text = marker::text("m1", 4);
        let block = |text: String| json!({"type": "text", "text": text});
        let prompt = json!({"type": "text", "text": "after the marker",
            "cache_control": {"type": "ephemeral"}});
        let sent = json!({"messages": [
            {"role": "user", "content": [
                block(format!("{text}\n")),
                block(format!("{}\n", marker::CAVEAT)),
                block(format!("{}\n", marker::command_record(&text))),
                block(format!("{}\n", marker::COMPACTED)),
                prompt.clone(),
            ]},
            {"role": "system", "content": []},
        ]});
        let entry = id(&json!({"role": "user", "content": [prompt]}));
        assert_eq!(turn_prompt(&sent), Some(entry.clone()));
        assert_eq!(first_entry(&sent), Some(entry));
        // A message that only looks like one, its records not Claude Code's, is named whole.
        let mut other = sent.clone();
        other["messages"][0]["content"][3] =
            block("<local-command-stdout>Compacted</local-command-stdout>\n".into());
        assert_eq!(first_entry(&other), Some(id(&other["messages"][0])));
    }
}
