//! The lineage a compaction step reads, as questions rather than as a complete list of
//! messages.
//!
//! Tagging needs only the entries appended since the last tagging, Setup's model and
//! the overhead learner need the newest user model and the newest measured request, the
//! estimate needs character totals and the few parts a plan edits, and rendering needs
//! the messages a plan's edits name. A source answers each question directly; the
//! runner's store-backed source answers from small per-entry rows and reads a message
//! body only when the question is about that message. [`FullSlice`] answers the same
//! questions from a complete list of parsed messages, exactly as the service answered
//! them before sources existed, and stays as the reference the store-backed answers are
//! checked against.
use super::opencode::{self, MessageFacts, Overflow, RenderLookup, WrittenMarker};
use crate::bridge::shim::Edit as ShimEdit;
use serde_json::Value;
use std::borrow::Cow;
use thalamus_runner_core::compaction::{
    source::Source, store::Error as EngineError, Plan, Transcript,
};

/// Facts about the first entries of a lineage, each as the slice function named on it
/// would answer over those entries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LineageFacts {
    /// [`opencode::model_of`]: the newest user message that names its model.
    pub model: Option<(String, String)>,
    /// [`opencode::last_usage`].
    pub usage: Option<(u64, u64, u64, u64)>,
    /// The newest measured request, as `(ordinal, tokens)`: [`opencode::measured_input`]
    /// from ordinal 0.
    pub reading: Option<(u64, u64)>,
    /// The newest provider overflow refusal and its ordinal.
    pub overflow: Option<(u64, Overflow)>,
    /// The characters [`opencode::estimate`] counts under an empty plan.
    pub chars: u64,
}

impl LineageFacts {
    /// [`opencode::measured_input`]: the newest reading at or after ordinal `from`.
    pub fn measured_input(&self, from: u64) -> Option<(u64, u64)> {
        self.reading.filter(|(ordinal, _)| *ordinal >= from)
    }
}

pub trait EntrySource: Source + Send + Sync {
    fn first_ordinal(&self) -> u64 {
        self.first().unwrap_or(0)
    }
    fn ordinal_at_index(&self, index: u64) -> Result<Option<u64>, crate::Error> {
        Ok(self
            .first()
            .filter(|_| index < self.len() as u64)
            .map(|first| first + index))
    }
    /// The parsed messages at positions `from..`: the entries appended since a reader
    /// that saw `from` entries.
    fn messages(&self, from: u64) -> Result<Vec<(u64, Value)>, crate::Error>;
    /// One parsed message.
    fn message(&self, ordinal: u64) -> Result<Option<Value>, crate::Error>;
    /// Whether the run that wrote the entry at `ordinal` rendered tags: the bit that
    /// decides whether the model's text in it is cleaned on every exposure.
    fn tag_rendered(&self, ordinal: u64) -> Result<bool, crate::Error>;
    /// Facts about the first `count` entries.
    fn facts(&self, count: u64) -> Result<LineageFacts, crate::Error>;
    /// The message id of the first entry after `ordinal` that the host wrote, rather
    /// than the runner (a send delivered with a tool result).
    fn host_after(&self, ordinal: u64) -> Result<Option<String>, crate::Error>;
    /// [`opencode::estimate`] of the whole lineage under `plan`.
    fn estimate(&self, plan: &Plan) -> Result<u64, crate::Error>;
    /// [`opencode::render`] of `plan` over the whole lineage. The outer error is the
    /// source's own; the inner one is the renderer's.
    fn render(
        &self,
        plan: &Plan,
        marker: Option<&WrittenMarker>,
    ) -> Result<Result<Vec<ShimEdit>, &'static str>, crate::Error>;
    /// [`opencode::marker_pair`] over the whole lineage.
    fn marker_pair(
        &self,
        native_session: &str,
        tail: Option<&str>,
        now_ms: u64,
    ) -> Result<Option<(Value, Value)>, crate::Error>;
}

/// A complete list of parsed messages, ordinal `n` at position `n`, answering every
/// question with the slice functions in [`opencode`].
pub struct FullSlice {
    entries: Vec<(u64, Value)>,
    tag_rendered: Vec<bool>,
    transcript: Vec<Transcript>,
}

impl FullSlice {
    /// Entries none of whose writing runs rendered tags.
    pub fn new(entries: Vec<(u64, Value)>) -> Self {
        Self::with_tag_rendered(entries, Vec::new())
    }

    /// Entries with whether each one's writing run rendered tags, by position.
    pub fn with_tag_rendered(entries: Vec<(u64, Value)>, tag_rendered: Vec<bool>) -> Self {
        let transcript = opencode::transcript(&entries, &tag_rendered);
        Self {
            entries,
            tag_rendered,
            transcript,
        }
    }
}

impl Source for FullSlice {
    fn first(&self) -> Option<u64> {
        Source::first(&self.transcript[..])
    }
    fn len(&self) -> usize {
        self.transcript.len()
    }
    fn mid_at_index(&self, index: usize) -> Result<Option<String>, EngineError> {
        self.transcript[..].mid_at_index(index)
    }
    fn last_mid(&self) -> Result<Option<String>, EngineError> {
        self.transcript[..].last_mid()
    }
    fn mid_at(&self, ordinal: u64) -> Result<Option<String>, EngineError> {
        self.transcript[..].mid_at(ordinal)
    }
    fn entry_at(&self, ordinal: u64) -> Result<Option<Cow<'_, Transcript>>, EngineError> {
        self.transcript[..].entry_at(ordinal)
    }
    fn suffix(&self, from: usize) -> Result<Cow<'_, [Transcript]>, EngineError> {
        self.transcript[..].suffix(from)
    }
    fn rebuild_snapshot(&self) -> Result<Cow<'_, [Transcript]>, EngineError> {
        self.transcript[..].rebuild_snapshot()
    }
}

impl EntrySource for FullSlice {
    fn ordinal_at_index(&self, index: u64) -> Result<Option<u64>, crate::Error> {
        Ok(self
            .entries
            .get(usize::try_from(index)?)
            .map(|(ordinal, _)| *ordinal))
    }
    fn messages(&self, from: u64) -> Result<Vec<(u64, Value)>, crate::Error> {
        Ok(self
            .entries
            .iter()
            .skip(usize::try_from(from)?)
            .cloned()
            .collect())
    }
    fn message(&self, ordinal: u64) -> Result<Option<Value>, crate::Error> {
        Ok(self
            .entries
            .iter()
            .find(|(at, _)| *at == ordinal)
            .map(|(_, message)| message.clone()))
    }
    fn tag_rendered(&self, ordinal: u64) -> Result<bool, crate::Error> {
        Ok(self
            .entries
            .iter()
            .position(|(at, _)| *at == ordinal)
            .and_then(|index| self.tag_rendered.get(index))
            .copied()
            .unwrap_or(false))
    }
    fn facts(&self, count: u64) -> Result<LineageFacts, crate::Error> {
        let entries = &self.entries[..usize::try_from(count)?.min(self.entries.len())];
        Ok(LineageFacts {
            model: opencode::model_of(entries),
            usage: opencode::last_usage(entries),
            reading: opencode::measured_input(entries, 0),
            overflow: entries.iter().rev().find_map(|(ordinal, message)| {
                opencode::overflow(message).map(|overflow| (*ordinal, overflow))
            }),
            chars: entries
                .iter()
                .map(|(_, message)| opencode::message_facts(message).chars)
                .sum(),
        })
    }
    fn host_after(&self, ordinal: u64) -> Result<Option<String>, crate::Error> {
        Ok(self
            .entries
            .iter()
            .skip(usize::try_from(ordinal)? + 1)
            .find(|(_, m)| !opencode::delivered_send(m))
            .and_then(|(_, m)| m["info"]["id"].as_str())
            .map(str::to_owned))
    }
    fn estimate(&self, plan: &Plan) -> Result<u64, crate::Error> {
        Ok(opencode::estimate(&self.entries, plan))
    }
    fn render(
        &self,
        plan: &Plan,
        marker: Option<&WrittenMarker>,
    ) -> Result<Result<Vec<ShimEdit>, &'static str>, crate::Error> {
        Ok(opencode::render(plan, &self.transcript, marker))
    }
    fn marker_pair(
        &self,
        native_session: &str,
        tail: Option<&str>,
        now_ms: u64,
    ) -> Result<Option<(Value, Value)>, crate::Error> {
        Ok(opencode::marker_pair(
            &self.entries,
            native_session,
            tail,
            now_ms,
        ))
    }
}

/// Facts folded entry by entry: what the store keeps beside each entry so a reader can
/// answer [`LineageFacts`] for any prefix from one row.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Folded {
    /// The characters of ordinals `0..=ordinal`.
    pub chars_through: u64,
    /// The newest entry so far, for each property, by ordinal.
    pub model_user: Option<u64>,
    pub marker_user: Option<u64>,
    pub path: Option<u64>,
    pub reading: Option<u64>,
    pub overflow: Option<u64>,
    /// The newest user message that starts a new run (`RunFold::starts`).
    pub turn_user: Option<u64>,
}

impl Folded {
    /// The row of entry `ordinal`, from the row before it (`None` for ordinal 0).
    pub fn next(previous: Option<&Folded>, ordinal: u64, own: &MessageFacts) -> Folded {
        let base = previous.cloned().unwrap_or_default();
        let newest = |is: bool, before: Option<u64>| if is { Some(ordinal) } else { before };
        Folded {
            chars_through: base.chars_through + own.chars,
            model_user: newest(own.model.is_some(), base.model_user),
            marker_user: newest(own.marker_user, base.marker_user),
            path: newest(own.path, base.path),
            reading: newest(own.reading.is_some(), base.reading),
            overflow: newest(own.overflow.is_some(), base.overflow),
            turn_user: newest(own.run.starts, base.turn_user),
        }
    }
}

/// A lineage's entries for [`render_with`](opencode::render_with) when the source can
/// fail: wraps the renderer's lookups and the first retained message identity.
pub struct Lookup<'a, M, L, P> {
    pub first: Option<(u64, String)>,
    pub mid_at: &'a M,
    pub last: &'a L,
    pub part: &'a P,
}

impl<M, L, P> RenderLookup for Lookup<'_, M, L, P>
where
    M: Fn(u64) -> Result<Option<String>, crate::Error>,
    L: Fn() -> Result<Option<(u64, String)>, crate::Error>,
    P: Fn(&str, &str) -> Result<Option<(u32, bool)>, crate::Error>,
{
    type Error = crate::Error;
    fn first(&self) -> Result<Option<(u64, String)>, crate::Error> {
        Ok(self.first.clone())
    }
    fn mid_at(&self, ordinal: u64) -> Result<Option<String>, crate::Error> {
        (self.mid_at)(ordinal)
    }
    fn last(&self) -> Result<Option<(u64, String)>, crate::Error> {
        (self.last)()
    }
    fn part(&self, mid: &str, key: &str) -> Result<Option<(u32, bool)>, crate::Error> {
        (self.part)(mid, key)
    }
}
