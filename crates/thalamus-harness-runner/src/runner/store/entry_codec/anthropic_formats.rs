use crate::native_tools::OUTCOME_UNKNOWN_MESSAGE;
use cortexkit_role_llm_runner::attribution::host_frames::{
    CLAUDE_CODE_MID_TURN, CLAUDE_CODE_MID_TURN_HEAD, CLAUDE_CODE_MID_TURN_TAIL,
    CLAUDE_CODE_MID_TURN_TAIL_FOLLOWED,
};
use cortexkit_role_llm_runner::attribution::HostFrame;
use serde_json::{json, Value};

/// The members a block may have to count as a whole text block.
pub const TEXT_MEMBERS: [&str; 3] = ["type", "text", "cache_control"];

/// One block of a user message, as far as the image-note reader tells blocks apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Block<'a> {
    Image,
    Document,
    /// A whole text block ([`TEXT_MEMBERS`]) and its text.
    Text(&'a str),
    /// Any other block, a text block with other members included.
    Other,
}

/// How the image-note reader sees `block`, a block of a message read as a value.
pub fn block_of(block: &Value) -> Block<'_> {
    match block["type"].as_str() {
        Some("image") => Block::Image,
        Some("document") => Block::Document,
        Some("text") => match (block.as_object(), block["text"].as_str()) {
            (Some(members), Some(text))
                if members
                    .keys()
                    .all(|key| TEXT_MEMBERS.contains(&key.as_str())) =>
            {
                Block::Text(text)
            }
            _ => Block::Other,
        },
        _ => Block::Other,
    }
}

/// The line Claude Code 2.1.318 puts before a steer's text when it hands the steer to the
/// model mid-turn, in exactly this wording. Nothing else in the release's messages starts
/// with it. `real_claude_code_takes_a_slash_send_as_plain_user_text` proves the wording,
/// so a Claude Code update has to pass that test again.
pub const STEER_WRAPPER: &str = CLAUDE_CODE_MID_TURN_HEAD;

/// The text Claude Code puts after a steer's words when it hands the steer to the model
/// mid-turn. Together with [`STEER_WRAPPER`] it surrounds the words in one text part.
/// `real_claude_code_each_senders_send_starts_a_row_naming_it` proves the wording.
pub const STEER_TAIL: &str = CLAUDE_CODE_MID_TURN_TAIL;

/// The words between the host's exact wrapper and tail, after the mark has been removed
/// by the journal reader. Only the carrier of a single mid-turn send is eligible.
pub fn steer_words(message: &Value) -> Option<&str> {
    steer_parts(message).map(|(_, _, words)| words)
}

fn text_of(block: &Value) -> Option<&str> {
    match block_of(block) {
        Block::Text(text) => Some(text),
        _ => None,
    }
}

fn framed_words(text: &str) -> Option<&str> {
    let words = text.strip_prefix(STEER_WRAPPER)?.strip_suffix(STEER_TAIL)?;
    (!words.is_empty()).then_some(words)
}

/// Claude Code 2.1.332 puts a mid-turn message into the user message that carries the
/// step's tool results, after all of them. Skip those results
/// without looking inside them: a tool's output is never a person's steer.
fn after_results(blocks: &[Value]) -> Option<(usize, &[Value])> {
    let part = blocks
        .iter()
        .position(|block| block["type"] != "tool_result")?;
    (part != 0).then(|| (part, &blocks[part..]))
}

fn steer_parts(message: &Value) -> Option<(usize, &str, &str)> {
    let (part, text) = match (message["role"].as_str(), &message["content"]) {
        (Some("system"), Value::String(text)) => (0, text.as_str()),
        (Some("system"), Value::Array(blocks)) if blocks.len() == 1 => (0, text_of(&blocks[0])?),
        (Some("user"), Value::Array(blocks)) => {
            // A host frame points to the one text part enclosing a send; it cannot
            // represent a batch of sends in separate parts.
            let (part, remaining) = after_results(blocks)?;
            let [last] = remaining else {
                return None;
            };
            (part, text_of(last)?)
        }
        _ => return None,
    };
    Some((part, text, framed_words(text)?))
}

/// Multiple sends still belong to the running turn. Claude Code may add one line feed at
/// the seam between two texts.
pub(crate) fn is_merged_steer(message: &Value) -> bool {
    if message["role"] != "user" {
        return false;
    }
    message["content"].as_array().is_some_and(|blocks| {
        after_results(blocks).is_some_and(|(_, texts)| {
            texts.iter().enumerate().all(|(at, block)| {
                text_of(block).is_some_and(|text| {
                    framed_words(text).is_some()
                        || (at + 1 < texts.len()
                            && text.strip_suffix('\n').and_then(framed_words).is_some())
                })
            })
        })
    })
}

/// A call that ended without a result: the model reads `text` as its error.
pub(crate) fn refusal(text: &str) -> Value {
    json!({"content": [{"type": "text", "text": text}], "isError": true})
}

/// A settled outcome as MCP's tool result, also used to measure a recorded reply's text.
pub(crate) fn outcome_result(outcome: &Value, provider: Option<&str>) -> Value {
    match outcome["outcome"].as_str() {
        Some("completed") => completed(&outcome["result"]),
        Some("outcome_unknown") => {
            let mut outcome = outcome.clone();
            outcome["message"] = json!(OUTCOME_UNKNOWN_MESSAGE);
            refusal(&outcome.to_string())
        }
        Some("provider_unavailable") => {
            let provider = provider
                .or(outcome["provider"].as_str())
                .unwrap_or("unknown");
            refusal(&format!("provider_unavailable: {provider}"))
        }
        Some(_) => refusal(&outcome.to_string()),
        None => refusal(&json!({"outcome": "invalid_reply"}).to_string()),
    }
}

/// A provider's result: text and images in order, and its structured content as given.
fn completed(result: &Value) -> Value {
    let mut answer = completed_content(result);
    if result["isError"] == true {
        answer["isError"] = json!(true);
    }
    answer
}

fn completed_content(result: &Value) -> Value {
    if let Some(text) = result.as_str() {
        return json!({"content": [{"type": "text", "text": text}]});
    }
    if let Some(text) = result["output"].as_str() {
        return json!({"content": [{"type": "text", "text": text}]});
    }
    if let Some(parts) = result["content"].as_array() {
        let content: Vec<Value> = parts
            .iter()
            .filter_map(|part| match part["type"].as_str() {
                Some("text") => part["text"]
                    .as_str()
                    .map(|text| json!({"type": "text", "text": text})),
                Some("image") => match (part["data"].as_str(), part["mimeType"].as_str()) {
                    (Some(data), Some(mime)) => {
                        Some(json!({"type": "image", "data": data, "mimeType": mime}))
                    }
                    _ => None,
                },
                _ => None,
            })
            .collect();
        let mut answer = json!({"content": content});
        if let Some(structured) = result.get("structuredContent") {
            answer["structuredContent"] = structured.clone();
        }
        return answer;
    }
    json!({"content": [{"type": "text", "text": result.to_string()}]})
}

/// What a call is refused with, unrun, when two responses made a `tool_use` with its id:
/// which of them it belongs to can't be told.
pub const AMBIGUOUS: &str = "thalamus: tool_use id is ambiguous; not run";

/// What a call is refused with, unrun, when no response of the session holds its
/// `tool_use` id, so it has no key to be recorded under.
pub const NOT_FOUND: &str = "thalamus: tool_use id not found; not run";

/// A candidate only: the runner still has to match the send that landed here.
pub(crate) fn steer_frame(message: &Value) -> Option<(&str, HostFrame)> {
    let (part, text, words) = steer_parts(message)?;
    let fact = HostFrame::verified(u32::try_from(part).ok()?, CLAUDE_CODE_MID_TURN, text)?;
    Some((words, fact))
}

/// Read-side candidates, not delivery proof. Check each trailing part separately
/// so a broken wrapper cannot hide another send on the same tool-result message.
pub(crate) fn steer_frames(message: &Value) -> Vec<(&str, HostFrame)> {
    if message["role"] != "user" {
        return steer_frame(message).into_iter().collect();
    }
    let Some((start, blocks)) = message["content"].as_array().and_then(|b| after_results(b)) else {
        return Vec::new();
    };
    blocks
        .iter()
        .enumerate()
        .filter_map(|(i, block)| {
            let text = text_of(block)?;
            let framed = text.strip_prefix(STEER_WRAPPER)?;
            let words = if i + 1 < blocks.len() {
                framed.strip_suffix(CLAUDE_CODE_MID_TURN_TAIL_FOLLOWED)
            } else {
                None
            }
            .or_else(|| framed.strip_suffix(STEER_TAIL))?;
            if words.is_empty() {
                return None;
            }
            let frame =
                HostFrame::verified(u32::try_from(start + i).ok()?, CLAUDE_CODE_MID_TURN, text)?;
            Some((words, frame))
        })
        .collect()
}
