//! The sends of a stored message that holds several.
//!
//! Claude Code can write several sent messages into one of its own. During a turn each stands
//! in a text part of its own, framed by the host's words ([`super::steer_rows`]). What waits when
//! a turn ends it takes together, and joins the texts into one. A message that got no answer it
//! writes together with the next one, each in its own text parts. The message's own members can
//! name only one of the sends, so readers get this list beside them (llm-runner
//! `joined_sends`), and can show each message as its sender's own.

use super::store::records::SendFacts;
use super::{host, Refusal, Runner, SessionRecord};
use cortexkit_role_llm_runner::display::host_codes;
use cortexkit_role_llm_runner::read::JoinedSend;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::ops::Range;

/// What Claude Code puts between the texts that it joins, and behind a text that another text
/// part follows.
const SEPARATOR: &str = "\n";
/// The most sends of one message that are told apart. Claude Code takes what waits, which is a
/// few messages; more than this are left unnamed rather than searched for at length.
const MOST: usize = 16;

/// The item for one send whose exact words are bytes `words` of the text of stored part `part`.
/// `None` for a send whose sender isn't known: such a record is older than the names.
pub(super) fn item(part: u32, words: Range<usize>, facts: &SendFacts) -> Option<JoinedSend> {
    let (start, end) = (words.start as u64, words.end as u64);
    let mut item = JoinedSend::new(part, start, end, facts.sender.clone()?);
    item.send_id.clone_from(&facts.send_id);
    item.client_message_id.clone_from(&facts.client_message_id);
    item.speaks_for.clone_from(&facts.marks.speaks_for);
    item.notice = facts.marks.notice;
    Some(item)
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
    let digests: Option<Vec<String>> = deliveries
        .iter()
        .map(|sent| sent.sent_text_sha256())
        .collect();
    let Some(digests) = digests.filter(|_| !texts.is_empty()) else {
        return Vec::new();
    };
    let mut search = Search {
        texts: &texts,
        left: digests.into_iter().map(Some).collect(),
        found: Vec::new(),
        every_send: true,
    };
    if !search.from(0, 0) {
        return Vec::new();
    }
    let sends = search.found.into_iter().map(|(text, words, send)| {
        let (part, _) = texts[text];
        item(part, words, deliveries[send])
    });
    sends.collect::<Option<_>>().unwrap_or_default()
}

/// Which of `digests`, each of one send's text, stand in `message` beside words that are none of
/// theirs: a text part counts when it is made up of such texts alone. Claude Code's own word that
/// the turn was stopped counts as such words, because it gives the message a new id as well. Empty
/// for a message with a single text part, which holds no message but its own.
pub(super) fn beside_others(message: &Value, digests: Vec<String>) -> Vec<usize> {
    let texts = texts(message);
    if texts.len() < 2 && !holds_a_stop_word(message) {
        return Vec::new();
    }
    let mut left: Vec<Option<String>> = digests.into_iter().map(Some).collect();
    for text in texts.chunks(1) {
        let mut search = Search {
            texts: text,
            left,
            found: Vec::new(),
            every_send: false,
        };
        search.from(0, 0);
        left = search.left;
    }
    let found = left.iter().enumerate().filter(|(_, left)| left.is_none());
    found.map(|(at, _)| at).collect()
}

/// The message's text parts that hold words of a send, with their positions among its parts.
fn texts(message: &Value) -> Vec<(u32, &str)> {
    if let Some(text) = message["content"].as_str() {
        return vec![(0, text)];
    }
    let blocks = message["content"].as_array().into_iter().flatten();
    blocks
        .enumerate()
        .filter(|(_, block)| block["type"] == "text")
        .filter_map(|(at, block)| Some((u32::try_from(at).ok()?, block["text"].as_str()?)))
        .filter(|(_, text)| !text.is_empty() && !says_stopped(text))
        .collect()
}

fn holds_a_stop_word(message: &Value) -> bool {
    let mut blocks = message["content"].as_array().into_iter().flatten();
    blocks.any(|block| block["text"].as_str().is_some_and(says_stopped))
}

/// Whether Claude Code wrote `text` itself, to say that the person stopped the turn.
fn says_stopped(text: &str) -> bool {
    [
        host_codes::INTERRUPTED_TEXT,
        host_codes::INTERRUPTED_FOR_TOOL_USE_TEXT,
    ]
    .iter()
    .any(|marker| text == *marker || Some(text) == marker.strip_suffix(SEPARATOR))
}

impl Runner {
    /// The facts of the send that wrote user message `mid`, and each send when Claude Code joined
    /// several into it. For a message whose words stand between words of the host's own, as a
    /// steer's do, `steer_rows` finds the sends instead.
    pub(super) fn sent_beside(
        &self,
        reference: &str,
        session: &SessionRecord,
        mid: &str,
        message: &Value,
    ) -> Result<(SendFacts, Vec<JoinedSend>), Refusal> {
        if session.harness == host::CLAUDE_CODE {
            let sends = self
                .store
                .snapshot(reference, |tx| tx.message_send_deliveries(mid))?;
            let joined = of_joined_text(message, &sends);
            return Ok((SendFacts::of_message(sends).unwrap_or_default(), joined));
        }
        let facts = self
            .store
            .snapshot(reference, |tx| tx.message_send_facts(mid))?;
        Ok((facts.or_own_prompt(&session.harness, message), Vec::new()))
    }
}

/// Finds each send's words by their digest alone: the runner keeps no text that the harness
/// holds already.
struct Search<'a> {
    texts: &'a [(u32, &'a str)],
    /// The digests of the sends not found yet.
    left: Vec<Option<String>>,
    /// The text, the words in it, and the send.
    found: Vec<(usize, Range<usize>, usize)>,
    /// Whether the texts must hold all the sends, not only some of them.
    every_send: bool,
}

impl Search<'_> {
    /// Whether the sends left make up everything from byte `start` of text `text` on.
    fn from(&mut self, text: usize, start: usize) -> bool {
        let Some(&(_, whole)) = self.texts.get(text) else {
            return !self.every_send || self.left.iter().all(Option::is_none);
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
            let goes_on = if end == rest.len() || &rest[end..] == SEPARATOR {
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
