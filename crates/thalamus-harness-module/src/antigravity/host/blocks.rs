//! The blocks of a reply in the order the model wrote them, for the readers that ask for it
//! (llm-runner `block_order`).
//!
//! The agent streams a reply's thinking and its words. Each is one block, however often the two
//! take turns, because the agent stores each as one text. A block is announced with its first
//! piece. The agent tells of a call only in the stored step, which has all words before the
//! calls, so the calls are announced when the step is indexed. The thinking stands beside the
//! stored message, not in it: its place in the order stays empty there.

use super::*;
use crate::bridge::shim_v4::{block_started, display_ended, with_delta_part, BlockMessage};
use crate::runner::thinking;
use cortexkit_role_llm_runner::live::block_kinds;
use std::collections::BTreeMap;

#[derive(Debug, PartialEq, Eq)]
enum Block {
    Thinking,
    Words,
    Call { id: String, name: String },
}

impl Block {
    fn start(&self, mid: &str, order: u32) -> Value {
        let message = BlockMessage::Mid(mid);
        match self {
            Self::Thinking => with_delta_part(
                block_started(message, order, block_kinds::REASONING, None),
                thinking::PART,
            ),
            Self::Words => with_delta_part(
                block_started(message, order, block_kinds::TEXT, None),
                WORDS,
            ),
            Self::Call { id, name } => {
                block_started(message, order, block_kinds::TOOL_CALL, Some((id, name)))
            }
        }
    }
}

/// The part of a step that holds the reply's words, live and stored.
pub(super) const WORDS: &str = "0";

#[derive(Default)]
struct Step {
    blocks: Vec<Block>,
    /// How many of them readers were told of.
    announced: usize,
}

impl Step {
    fn add(&mut self, block: Block) {
        if !self.blocks.contains(&block) {
            self.blocks.push(block);
        }
    }

    /// The announcements still to be made, in order.
    fn starts(&mut self, mid: &str) -> Vec<Value> {
        let from = std::mem::replace(&mut self.announced, self.blocks.len());
        (from..self.blocks.len())
            .map(|at| {
                let order = u32::try_from(at).expect("a reply's blocks fit in u32");
                self.blocks[at].start(mid, order)
            })
            .collect()
    }
}

pub(super) struct Blocks {
    steps: BTreeMap<i64, Step>,
    /// The newest step whose blocks are complete.
    through: i64,
}

impl Default for Blocks {
    fn default() -> Self {
        Self {
            steps: BTreeMap::new(),
            through: -1,
        }
    }
}

impl Blocks {
    /// A turn starts after step `floor`. What is left of an earlier turn is never stored, and
    /// the agent can give its step's number to another reply.
    pub fn begin(&mut self, floor: i64) {
        *self = Self {
            steps: BTreeMap::new(),
            through: floor,
        };
    }

    /// What readers get before the live piece `event` of step `idx`.
    pub fn before(&mut self, idx: i64, event: &Value) -> Vec<Value> {
        let Some(mid) = event["mid"].as_str().filter(|_| idx > self.through) else {
            return Vec::new();
        };
        let step = self.steps.entry(idx).or_default();
        step.add(match event["part"] == thinking::PART {
            true => Block::Thinking,
            false => Block::Words,
        });
        step.starts(mid)
    }

    /// Step `idx` is stored whole as `body`: announce what readers don't know of it yet and
    /// say that nothing more comes.
    pub fn finish(&mut self, idx: i64, body: &Value) -> Vec<Value> {
        let Some(mid) = body["id"].as_str() else {
            return Vec::new();
        };
        // Kept until a later step is finished: a step whose storing failed is finished again.
        self.steps.retain(|step, _| *step >= idx);
        self.through = self.through.max(idx);
        let step = self.steps.entry(idx).or_default();
        for part in body["parts"].as_array().into_iter().flatten() {
            let call = &part["functionCall"];
            if let Some((id, name)) = call["id"].as_str().zip(call["name"].as_str()) {
                step.add(Block::Call {
                    id: id.to_owned(),
                    name: crate::neutral::antigravity::reader_tool_name(name).to_owned(),
                });
            } else if part["text"].is_string() {
                step.add(Block::Words);
            }
        }
        let mut frames = step.starts(mid);
        frames.push(display_ended(mid));
        frames
    }

    /// Readers are told to drop all live words, because the agent threw away the replies up to
    /// `newest`. A later one still being written is announced again with its next piece.
    pub fn withdraw(&mut self, newest: i64) {
        self.steps.retain(|step, _| *step > newest);
        for step in self.steps.values_mut() {
            step.announced = 0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn piece(part: &str) -> Value {
        json!({"type": "text_delta", "mid": "step-3", "part": part, "delta": "x"})
    }

    /// What was announced: each block's place, its kind and the call it is.
    fn announced(frames: &[Value]) -> Vec<(&str, &str, &str)> {
        frames
            .iter()
            .filter(|frame| frame["kind"] == "block_started")
            .map(|frame| {
                let text = |member: &str| frame[member].as_str().unwrap_or_default();
                (text("part"), text("block"), text("tool_call_id"))
            })
            .collect()
    }

    #[test]
    fn blocks_are_announced_once_in_the_order_they_came() {
        let body = json!({"id": "step-3", "parts": [
            {"text": "words"},
            {"functionCall": {"id": "a", "name": "mcp_thalamus_echo", "args": {}}},
            {"functionCall": {"id": "b", "name": "view_file", "args": {}}}]});
        let mut blocks = Blocks::default();
        let first = blocks.before(3, &piece(thinking::PART));
        assert_eq!(announced(&first), [("0", "reasoning", "")]);
        assert_eq!(first[0]["delta_part"], thinking::PART);
        assert!(blocks.before(3, &piece(thinking::PART)).is_empty());
        let words = blocks.before(3, &piece(WORDS));
        assert_eq!(announced(&words), [("1", "text", "")]);
        assert!(blocks.before(3, &piece(thinking::PART)).is_empty());
        let rest = blocks.finish(3, &body);
        assert_eq!(
            announced(&rest),
            [("2", "tool_call", "a"), ("3", "tool_call", "b")]
        );
        assert_eq!([&rest[0]["name"], &rest[1]["name"]], ["echo", "view_file"]);
        assert_eq!(*rest.last().unwrap(), display_ended("step-3"));
        assert!(
            blocks.before(3, &piece(WORDS)).is_empty(),
            "a late piece announces nothing"
        );
        assert_eq!(
            blocks.finish(3, &body),
            [display_ended("step-3")],
            "storing the step again announces nothing again"
        );

        // A reply that never streamed is announced whole, and one without words by its calls.
        let mut unseen = Blocks::default();
        assert_eq!(announced(&unseen.finish(3, &body)).len(), 3);
        let mut silent = Blocks::default();
        silent.before(3, &piece(thinking::PART));
        let call = json!({"id": "step-3", "parts": [body["parts"][1]]});
        assert_eq!(
            announced(&silent.finish(3, &call)),
            [("1", "tool_call", "a")]
        );
    }

    #[test]
    fn a_reply_still_being_written_is_announced_again_after_a_reset() {
        let mut blocks = Blocks::default();
        for idx in [2, 3] {
            blocks.before(idx, &piece(thinking::PART));
            blocks.before(idx, &piece(WORDS));
        }
        blocks.withdraw(2);
        assert!(!blocks.steps.contains_key(&2));
        let again = blocks.before(3, &piece(WORDS));
        assert_eq!(
            announced(&again),
            [("0", "reasoning", ""), ("1", "text", "")]
        );
        // The turn was cut, and the next one's first reply takes the same number.
        blocks.begin(2);
        let next = blocks.before(3, &piece(WORDS));
        assert_eq!(announced(&next), [("0", "text", "")]);
    }
}
