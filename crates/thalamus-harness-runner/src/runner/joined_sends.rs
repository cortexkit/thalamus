//! The sends of a stored message that holds several.
//!
//! Claude Code can write several sent messages into one of its own. During a turn each stands
//! in a text part of its own, framed by the host's words ([`super::steer_rows`]). What waits when
//! a turn ends it takes together, and joins the texts into one. The message's own members can
//! name only one of the sends, so readers get this list beside them (llm-runner
//! `joined_sends`), and can show each message as its sender's own.

use super::store::records::SendFacts;
use cortexkit_role_llm_runner::message_marks::SpeaksFor;
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::ops::Range;
use thalamus_harness::ledger::delivery_text_sha256;

/// What Claude Code puts between the texts that it joins.
const SEPARATOR: &str = "\n";
/// The most sends of one message that are told apart. Claude Code takes what waits, which is a
/// few messages; more than this are left unnamed rather than searched for at length.
const MOST: usize = 16;

/// One send: where its exact words stand in the message, and whose it is.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub(super) struct JoinedSend {
    /// The zero-based stored part, and the bytes of the words in its text.
    pub part: u32,
    pub start: u64,
    pub end: u64,
    pub sender: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_message_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub speaks_for: Option<SpeaksFor>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub notice: bool,
}

impl JoinedSend {
    /// `None` for a send whose sender isn't known: such a record is older than the names.
    pub fn new(part: u32, words: Range<usize>, facts: &SendFacts) -> Option<Self> {
        Some(Self {
            part,
            start: words.start as u64,
            end: words.end as u64,
            sender: facts.sender.clone()?,
            send_id: facts.send_id.clone(),
            client_message_id: facts.client_message_id.clone(),
            speaks_for: facts.marks.speaks_for.clone(),
            notice: facts.marks.notice,
        })
    }
}

/// The sends whose texts Claude Code joined into `message`: every one of `deliveries`, in the
/// order of their words. Empty when they don't make up its text exactly.
pub(super) fn of_joined_text(message: &Value, deliveries: &[SendFacts]) -> Vec<JoinedSend> {
    let deliveries: Vec<_> = deliveries
        .iter()
        .filter(|sent| sent.wrote_message)
        .collect();
    if !(2..=MOST).contains(&deliveries.len()) {
        return Vec::new();
    }
    let texts = texts(message);
    let digests: Option<Vec<String>> = deliveries.iter().map(|sent| digest(sent)).collect();
    let Some(digests) = digests.filter(|_| !texts.is_empty()) else {
        return Vec::new();
    };
    let mut search = Search {
        texts: &texts,
        left: digests.into_iter().map(Some).collect(),
        found: Vec::new(),
    };
    if !search.from(0, 0) {
        return Vec::new();
    }
    let sends = search.found.into_iter().map(|(text, words, send)| {
        let (part, _) = texts[text];
        JoinedSend::new(part, words, deliveries[send])
    });
    sends.collect::<Option<_>>().unwrap_or_default()
}

fn digest(facts: &SendFacts) -> Option<String> {
    let kept = facts.text_sha256.clone();
    kept.or_else(|| facts.text.as_deref().map(delivery_text_sha256))
}

/// The message's text parts that hold anything, with their positions among its parts.
fn texts(message: &Value) -> Vec<(u32, &str)> {
    if let Some(text) = message["content"].as_str() {
        return vec![(0, text)];
    }
    let blocks = message["content"].as_array().into_iter().flatten();
    blocks
        .enumerate()
        .filter(|(_, block)| block["type"] == "text")
        .filter_map(|(at, block)| Some((u32::try_from(at).ok()?, block["text"].as_str()?)))
        .filter(|(_, text)| !text.is_empty())
        .collect()
}

/// Finds each send's words by their digest alone: the runner keeps no text that the harness
/// holds already.
struct Search<'a> {
    texts: &'a [(u32, &'a str)],
    /// The digests of the sends not found yet.
    left: Vec<Option<String>>,
    /// The text, the words in it, and the send.
    found: Vec<(usize, Range<usize>, usize)>,
}

impl Search<'_> {
    /// Whether the sends left make up everything from byte `start` of text `text` on.
    fn from(&mut self, text: usize, start: usize) -> bool {
        let Some(&(_, whole)) = self.texts.get(text) else {
            return self.left.iter().all(Option::is_none);
        };
        let rest = &whole[start..];
        // A message can have line breaks of its own, so its end is any of them, or the end.
        let ends = rest
            .match_indices(SEPARATOR)
            .map(|(at, _)| at)
            .chain([rest.len()]);
        let (mut hasher, mut hashed) = (Sha256::new(), 0);
        for end in ends {
            hasher.update(&rest.as_bytes()[hashed..end]);
            hashed = end;
            if end == 0 {
                continue;
            }
            let digest = format!("{:x}", hasher.clone().finalize());
            let same = |left: &Option<String>| left.as_deref() == Some(digest.as_str());
            let Some(send) = self.left.iter().position(same) else {
                continue;
            };
            self.left[send] = None;
            self.found.push((text, start..start + end, send));
            let goes_on = if end == rest.len() {
                self.from(text + 1, 0)
            } else {
                self.from(text, start + end + SEPARATOR.len())
            };
            if goes_on {
                return true;
            }
            self.found.pop();
            self.left[send] = Some(digest);
        }
        false
    }
}

#[cfg(test)]
mod tests;
