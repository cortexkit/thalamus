//! The provider signatures of a message, read from the harness's own row.
//!
//! `signature.data` is always the standard base64 of the exact UTF-8 bytes of a text, which is
//! never decoded first. Which text depends on the kind of model:
//!
//! - Anthropic, also through Bedrock: the `signature`, or the `data` of a redacted block. The
//!   signature happens to be base64 itself. Decoding `data` once gives it back as it was.
//! - Gemini: the `thoughtSignature`.
//! - OpenAI Responses, also with a ChatGPT sign-in: the reasoning item as one JSON object with
//!   at least `type: "reasoning"`, `id`, `summary` and `encrypted_content`.
//! - OpenRouter: its `reasoning_details` as JSON.
//!
//! A provider accepts a signature only from the exact model that made it, so each carries the
//! provider and model the row names. A row that names none gives no signature: a guessed model
//! would make the destination send a signature its provider refuses.

use crate::runner::host::{CLAUDE_CODE, OPENCODE2, PI};
use crate::runner::provider_names::fleet_provider;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_llm_runner::display::host_codes::{
    SERVER_FALLBACK_PREFIX, SERVER_FALLBACK_USAGE_PREFIX,
};
use cortexkit_role_llm_runner::harness_move::Signature;
use serde_json::{json, Value};
use std::borrow::Cow;
use std::collections::HashMap;

/// Signatures the module and its sign-in plugins make up to mark their own notes.
const OWN: &str = "cortexkit-";

/// What a message's row says about one part besides its content.
#[derive(Default)]
pub(super) struct Sealed {
    pub signature: Option<Signature>,
    /// The provider hid the reasoning, so any text stored beside it is a stand-in.
    pub redacted: bool,
    /// The text as stored, on a text part. A signature over it fits no other text.
    pub text: Option<String>,
}

/// One stored block that can carry a signature.
struct Block<'a> {
    part: String,
    index: usize,
    value: Option<Cow<'a, str>>,
    redacted: bool,
    text: Option<&'a str>,
}

/// The signed and redacted parts of the reply `row`, by part id.
pub(super) fn of(harness: &str, row: &Value) -> HashMap<String, Sealed> {
    let (blocks, provider, model) = match harness {
        OPENCODE2 => (
            &row["content"],
            row["model"]["providerID"].as_str(),
            row["model"]["id"].as_str(),
        ),
        PI => (
            &row["message"]["content"],
            row["message"]["provider"].as_str(),
            row["message"]["model"].as_str(),
        ),
        // Claude Code runs only Anthropic's models and its rows name just the model.
        CLAUDE_CODE => (
            &row["message"]["content"],
            Some("anthropic"),
            row["model"].as_str(),
        ),
        // Antigravity stores signatures, but its rows don't name the model that made them.
        _ => return HashMap::new(),
    };
    let stored = blocks.as_array().map_or(&[][..], Vec::as_slice);
    let api = row["message"]["api"].as_str().unwrap_or_default();
    let mut blocks: Vec<Block<'_>> = stored
        .iter()
        .enumerate()
        .filter_map(|(index, block)| self::block(harness, api, index, block))
        .collect();
    if harness == OPENCODE2 {
        for (index, item) in opencode_items(stored) {
            if let Some(block) = blocks.iter_mut().find(|block| block.index == index) {
                block.value = Some(Cow::Owned(item));
            }
        }
    }
    let writers = Writers::of(&blocks, model.filter(|model| !model.is_empty()));
    let provider = provider.filter(|provider| !provider.is_empty());
    blocks
        .into_iter()
        .map(|block| {
            let signature = block
                .value
                .filter(|value| !value.trim().is_empty() && !value.starts_with(OWN))
                .and_then(|value| {
                    Some(Signature::new(
                        fleet_provider(provider?).to_owned(),
                        writers.at(block.index)?.to_owned(),
                        STANDARD.encode(value.as_bytes()),
                    ))
                });
            let sealed = Sealed {
                signature,
                redacted: block.redacted,
                text: block.text.map(str::to_owned),
            };
            (block.part, sealed)
        })
        .collect()
}

fn block<'a>(harness: &str, api: &str, index: usize, block: &'a Value) -> Option<Block<'a>> {
    let kind = block["type"].as_str()?;
    let position = || index.to_string();
    let call = || block["id"].as_str().map_or_else(position, str::to_owned);
    let (part, value, redacted) = match (harness, kind) {
        (OPENCODE2, "reasoning" | "text" | "tool") => {
            let native = &block["native"];
            let value = ["signature", "redactedData", "thoughtSignature"]
                .into_iter()
                .find_map(|name| native[name].as_str())
                .map(Cow::Borrowed)
                .or_else(|| {
                    let details = &native["reasoningDetails"];
                    router_details(details).then(|| Cow::Owned(details.to_string()))
                });
            let redacted = native["signature"].is_null() && native["redactedData"].is_string();
            (position(), value, redacted)
        }
        (PI, "thinking") => {
            let value = block["thinkingSignature"].as_str();
            (
                position(),
                value
                    .filter(|value| pi_reasoning(api, value))
                    .map(Cow::Borrowed),
                block["redacted"] == true,
            )
        }
        (PI, "toolCall") => {
            let value = block["thoughtSignature"].as_str();
            let value = match api {
                // Older sessions keep one OpenRouter detail on the call it is for.
                "openai-completions" => value
                    .map(|detail| format!("[{detail}]"))
                    .filter(|details| parsed_details(details))
                    .map(Cow::Owned),
                _ => value
                    .filter(|_| api.starts_with("google-"))
                    .map(Cow::Borrowed),
            };
            (call(), value, false)
        }
        (CLAUDE_CODE, "thinking") => (
            position(),
            block["signature"].as_str().map(Cow::Borrowed),
            false,
        ),
        (CLAUDE_CODE, "redacted_thinking") => {
            (position(), block["data"].as_str().map(Cow::Borrowed), true)
        }
        _ => return None,
    };
    Some(Block {
        part,
        index,
        value,
        redacted,
        text: (kind == "text").then(|| block["text"].as_str()).flatten(),
    })
}

/// Whether what Pi keeps as a reasoning block's signature is one. For the Responses APIs it
/// is the whole reasoning item as JSON. For the Chat Completions API it is OpenRouter's details
/// as JSON, or only the name of the field the text came in. An API this doesn't know can keep
/// anything there.
fn pi_reasoning(api: &str, value: &str) -> bool {
    if api.ends_with("-responses") {
        return serde_json::from_str::<Value>(value).is_ok_and(|item| {
            item["type"] == "reasoning"
                && item["id"].as_str().is_some_and(|id| !id.is_empty())
                && item["summary"].is_array()
                && item["encrypted_content"].is_string()
        });
    }
    if api == "openai-completions" {
        return parsed_details(value);
    }
    ["anthropic-", "bedrock-", "google-"]
        .iter()
        .any(|known| api.starts_with(known))
}

fn parsed_details(text: &str) -> bool {
    serde_json::from_str::<Value>(text).is_ok_and(|details| router_details(&details))
}

/// Whether `details` is a list of OpenRouter's `reasoning_details`.
fn router_details(details: &Value) -> bool {
    details.as_array().is_some_and(|details| {
        !details.is_empty()
            && details.iter().all(|detail| {
                detail["type"]
                    .as_str()
                    .is_some_and(|kind| kind.starts_with("reasoning."))
            })
    })
}

/// The OpenAI reasoning items OpenCode 2 took apart, each with the position of its first part.
/// OpenCode stores one part per summary of an item, all with the item's id. The encrypted
/// content comes with the end of the item, so only the last part's is complete.
fn opencode_items(blocks: &[Value]) -> Vec<(usize, String)> {
    struct Item<'a> {
        first: usize,
        id: &'a str,
        summary: Vec<Value>,
        encrypted: Option<&'a str>,
    }
    let mut items: Vec<Item<'_>> = Vec::new();
    for (index, block) in blocks.iter().enumerate() {
        let native = &block["native"];
        let id = native["itemId"].as_str().filter(|id| !id.is_empty());
        let Some(id) = id.filter(|_| block["type"] == "reasoning") else {
            continue;
        };
        let at = items
            .iter()
            .position(|item| item.id == id)
            .unwrap_or_else(|| {
                items.push(Item {
                    first: index,
                    id,
                    summary: Vec::new(),
                    encrypted: None,
                });
                items.len() - 1
            });
        let item = &mut items[at];
        if let Some(text) = block["text"].as_str().filter(|text| !text.is_empty()) {
            item.summary
                .push(json!({"type": "summary_text", "text": text}));
        }
        if let Some(encrypted) = native["reasoningEncryptedContent"].as_str() {
            item.encrypted = Some(encrypted);
        }
    }
    items
        .into_iter()
        .filter_map(|item| {
            let encrypted = item.encrypted.filter(|encrypted| !encrypted.is_empty())?;
            let whole = json!({
                "type": "reasoning", "id": item.id, "summary": item.summary,
                "encrypted_content": encrypted,
            });
            Some((item.first, whole.to_string()))
        })
        .collect()
}

/// Which model wrote which part of a reply. Anthropic can rerun a request on another model
/// while it answers. The row still names the model that was asked, and the sign-in plugin
/// stores what happened in made-up signatures: where the reply passed to the other model, or,
/// on later replies, which runs were counted.
enum Writers {
    /// One model wrote all of it. `None` when the row doesn't say which.
    One(Option<String>),
    /// The first model wrote what is stored before the position, the second the rest.
    Two(Option<String>, usize, String),
}

impl Writers {
    fn of(blocks: &[Block<'_>], asked: Option<&str>) -> Self {
        let marked = |prefix: &'static str| {
            blocks.iter().filter_map(move |block| {
                Some((block.index, block.value.as_deref()?.strip_prefix(prefix)?))
            })
        };
        let mut passed = marked(SERVER_FALLBACK_PREFIX);
        let asked = asked.map(str::to_owned);
        if let Some((at, models)) = passed.next() {
            let answered = models.split_once('|').map(|(_, answered)| answered);
            return match answered.filter(|model| !model.is_empty()) {
                Some(answered) if passed.next().is_none() => {
                    Self::Two(asked, at, answered.to_owned())
                }
                _ => Self::One(None),
            };
        }
        match marked(SERVER_FALLBACK_USAGE_PREFIX).next() {
            Some((_, counts)) => Self::One(
                serde_json::from_str::<Value>(counts)
                    .ok()
                    .and_then(|counts| {
                        let last = counts["iterations"].as_array()?.last()?;
                        Some(last["model"].as_str()?.to_owned())
                    })
                    .filter(|model| !model.is_empty()),
            ),
            None => Self::One(asked),
        }
    }

    fn at(&self, index: usize) -> Option<&str> {
        match self {
            Self::One(model) => model.as_deref(),
            Self::Two(before, at, _) if index < *at => before.as_deref(),
            Self::Two(_, _, after) => Some(after),
        }
    }
}
