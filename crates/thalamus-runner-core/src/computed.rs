//! Computed tag numbers: the number each part shows the model, worked out from the
//! transcript every time rather than stored per part.
//!
//! A number is the checkpoint (how many counted parts came before the cut) plus the
//! part's position among the counted parts the runner renders from the cut, in the
//! order it renders them. The contract crate owns the rules: which kinds count
//! ([`tags::counts`]), the numbering itself ([`tags::try_number_parts`]) and the cleaning of
//! the model's own text ([`tags::exposed_model_text`]). This module only feeds them a
//! runner's parts and keeps the answer so that each step does not start from scratch.
//!
//! Nothing durable is keyed by a number. A runner keys its state by the host's
//! identity, [`PartRef`] plus a content digest, and asks a [`Numbering`] which number
//! that identity shows in the current lineage, or which identity shows a number.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use cortexkit_role_llm_runner::tags::{self, PartKind, RenderedPart, TextWriter};

use crate::TagError;

/// One part by the host's own identity: its message id and its key within the
/// message. The key is opaque here; each runner decides what it is.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PartRef {
    pub mid: String,
    pub part: String,
}

impl PartRef {
    pub fn new(mid: impl Into<String>, part: impl Into<String>) -> Self {
        Self {
            mid: mid.into(),
            part: part.into(),
        }
    }
}

/// What a part holds, as the runner's host schema says. The runner reads its own
/// bytes; [`classify`] then decides the contract kind and the text every exposure
/// shows, so both runners apply the same rules.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Content {
    /// Text in a user message, including steers, reminders and delivered notices the
    /// runner stores as user messages.
    UserText(String),
    /// The model's own text, as stored (possibly holding tag notation it wrote).
    AssistantText(String),
    /// A tool result's text, error text included.
    ToolResultText(String),
    /// A tool result with images only and no non-empty text.
    ToolResultImageOnly,
    /// A tool result with non-image media and no non-empty text.
    ToolResultMediaOnly,
    /// Anything else, under the contract kind it maps to (reasoning, a tool call, a
    /// user attachment, a `turn_system` message, a marker). None of these count.
    Other(PartKind),
}

/// Classify a whole tool result and select the text block that receives its number
/// using the contract's rules.
/// Provider adapters supply blocks in their rendered order; structured values supply
/// no blocks. Later text blocks remain in the host payload, untouched by numbering.
pub fn tool_result(blocks: &[tags::ToolResultBlock<'_>]) -> Content {
    match tags::tool_result_kind(blocks) {
        PartKind::ToolResultText => {
            let index = tags::numbered_block_index(blocks).expect("text result has a carrier");
            let tags::ToolResultBlock::Text(text) = blocks[index] else {
                unreachable!("numbered block is text")
            };
            Content::ToolResultText(text.to_owned())
        }
        PartKind::ToolResultImageOnly => Content::ToolResultImageOnly,
        PartKind::ToolResultMediaOnly => Content::ToolResultMediaOnly,
        _ => Content::ToolResultText(String::new()),
    }
}

/// Who wrote a message's text, from the message's own record of whether its
/// producing run rendered tags. Never from the session's current setting: a session
/// that stops rendering tags still cleans what its tag-rendering runs wrote.
pub fn writer(tag_rendered: bool) -> TextWriter {
    if tag_rendered {
        TextWriter::TagRenderingRun
    } else {
        TextWriter::UntaggedRun
    }
}

/// A part's contract kind and, for a text part, the text every exposure shows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Classified {
    pub kind: PartKind,
    /// The exposed text: the model's text cleaned when a tag-rendering run wrote it,
    /// any other text unchanged. `None` for a part with no text.
    pub exposed: Option<String>,
}

/// Classify one part. The model's text is cleaned by the contract's rules when its
/// writer rendered tags; a text part whose exposed text is empty shows no number, so
/// it becomes [`PartKind::EmptyText`] and does not count.
pub fn classify(content: Content, writer: TextWriter) -> Classified {
    let text = |kind, text: String| Classified {
        kind: if text.is_empty() {
            PartKind::EmptyText
        } else {
            kind
        },
        exposed: Some(text),
    };
    match content {
        Content::UserText(raw) => text(PartKind::UserText, raw),
        Content::ToolResultText(raw) => Classified {
            kind: tags::tool_result_kind(&[tags::ToolResultBlock::Text(&raw)]),
            exposed: Some(raw),
        },
        Content::AssistantText(raw) => {
            let exposed = tags::exposed_model_text(writer, &raw).into_owned();
            text(PartKind::AssistantText, exposed)
        }
        Content::ToolResultImageOnly => Classified {
            kind: tags::tool_result_kind(&[tags::ToolResultBlock::Image]),
            exposed: None,
        },
        Content::ToolResultMediaOnly => Classified {
            kind: tags::tool_result_kind(&[tags::ToolResultBlock::Media]),
            exposed: None,
        },
        Content::Other(kind) => Classified {
            kind,
            exposed: None,
        },
    }
}

/// One part of the transcript as numbering sees it, given in storage order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Counted {
    pub id: PartRef,
    /// The runner's digest of the part's content: with the identity, the witness that
    /// a part the numbering already holds is still the same part.
    pub digest: String,
    pub kind: PartKind,
    /// Where the part renders, counting every rendered part. Only the order matters,
    /// and equal positions keep their storage order. A runner that renders a part away
    /// from where it stores it (a send delivered inside an earlier tool result) gives
    /// it the position it renders at.
    pub rendered_at: u64,
}

/// Where numbering starts. Today the runner's own stored anchor is the only source; a
/// host with its own compaction markers or a Setup checkpoint adds its sources here and
/// resolves them with [`tags::anchor`] before numbering.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AnchorSource {
    /// The checkpoint and cut the runner stored for the session ([`crate::TagStore`]).
    /// No cut means the session's first message.
    Stored {
        checkpoint: u64,
        cut: Option<String>,
    },
}

impl AnchorSource {
    fn resolve(&self) -> (u64, Option<&str>) {
        match self {
            Self::Stored { checkpoint, cut } => (*checkpoint, cut.as_deref()),
        }
    }
}

/// Everything a numbering depends on besides the parts: when any of it changes, the
/// numbers are computed again from the cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Basis {
    pub session: String,
    pub lineage: String,
    pub anchor: AnchorSource,
}

impl Basis {
    pub fn new(
        session: impl Into<String>,
        lineage: impl Into<String>,
        anchor: AnchorSource,
    ) -> Self {
        Self {
            session: session.into(),
            lineage: lineage.into(),
            anchor,
        }
    }

    /// The checkpoint numbering starts after.
    pub fn checkpoint(&self) -> u64 {
        self.anchor.resolve().0
    }

    /// The first retained message, or `None` for the session's first message.
    pub fn cut(&self) -> Option<&str> {
        self.anchor.resolve().1
    }
}

/// The numbers of one lineage's parts from the cut: each counted part's number, the
/// part that shows each number, and the next number. Always equal to a fresh
/// computation from the cut over the same parts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Numbering {
    basis: Basis,
    /// Unique in the process for each fresh computation, and kept by an extension, so a
    /// consumer that caches rendered bytes knows when an earlier number may differ.
    generation: u64,
    numbers: HashMap<PartRef, u64>,
    /// The part showing number `checkpoint + 1 + i` at index `i`.
    by_number: Vec<PartRef>,
    /// Where the cut's first part sits in the stream.
    start: usize,
    /// How many stream parts this numbering covers, the cut's predecessors included.
    covered: usize,
    /// The last covered part's identity and digest.
    tail: Option<(PartRef, String)>,
    /// The highest rendering position numbered so far.
    last_rendered: Option<u64>,
    /// The basis names a cut, but the stream held no parts yet: a head whose history
    /// hasn't been reported. Nothing is numbered, and the next observation computes
    /// again from the cut instead of extending from the stream's start.
    awaiting_cut: bool,
}

impl Numbering {
    /// Number `stream`, every part of the lineage in storage order, from the basis's
    /// cut. Refused when the cut is not in a non-empty stream, when one identity
    /// appears twice, or when the checkpoint plus the counted parts would not fit a
    /// `u64` ([`TagError::NumberingOverflow`]): numbering past the top would give two
    /// parts one number. An empty stream numbers nothing and waits for its cut: a
    /// head anchored by a Setup checkpoint holds no entries until its host reports
    /// the history the cut is in.
    pub fn compute(basis: Basis, stream: &[Counted]) -> Result<Self, TagError> {
        static GENERATIONS: AtomicU64 = AtomicU64::new(1);
        let start = match basis.cut() {
            None => 0,
            Some(cut) => match stream.iter().position(|part| part.id.mid == cut) {
                Some(at) => at,
                None if stream.is_empty() => {
                    return Ok(Self {
                        numbers: HashMap::new(),
                        by_number: Vec::new(),
                        start: 0,
                        covered: 0,
                        tail: None,
                        last_rendered: None,
                        awaiting_cut: true,
                        basis,
                        generation: GENERATIONS.fetch_add(1, Ordering::Relaxed),
                    })
                }
                None => {
                    return Err(TagError::CutMissing {
                        session: basis.session.clone(),
                        cut: cut.to_owned(),
                    })
                }
            },
        };
        let mut numbering = Self {
            numbers: HashMap::new(),
            by_number: Vec::new(),
            start,
            covered: start,
            tail: None,
            last_rendered: None,
            awaiting_cut: false,
            basis,
            generation: GENERATIONS.fetch_add(1, Ordering::Relaxed),
        };
        numbering.number(&stream[start..])?;
        numbering.covered = stream.len();
        numbering.tail = stream
            .last()
            .map(|part| (part.id.clone(), part.digest.clone()));
        Ok(numbering)
    }

    /// Number `parts`, all of which render after every part numbered so far.
    fn number(&mut self, parts: &[Counted]) -> Result<(), TagError> {
        let highest = self.highest();
        // Rendered order, never storage order. The sort is stable, so parts at one
        // position keep the order they are stored in.
        let mut order: Vec<usize> = (0..parts.len()).collect();
        order.sort_by_key(|&index| parts[index].rendered_at);
        let rendered: Vec<RenderedPart> = order
            .iter()
            .map(|&index| RenderedPart::new(parts[index].kind, parts[index].rendered_at))
            .collect();
        // The contract's numbering refuses parts that would pass `u64::MAX` rather
        // than repeat a number; that refusal is returned as `NumberingOverflow`.
        let numbers = tags::try_number_parts(highest, &rendered).map_err(|overflow| {
            TagError::NumberingOverflow {
                session: self.basis.session.clone(),
                checkpoint: overflow.checkpoint,
                counted: overflow.counted,
            }
        })?;
        for (at, number) in numbers.into_iter().enumerate() {
            let part = &parts[order[at]];
            if let Some(number) = number {
                if self.numbers.insert(part.id.clone(), number).is_some() {
                    return Err(TagError::DuplicatePart {
                        session: self.basis.session.clone(),
                        mid: part.id.mid.clone(),
                        part: part.id.part.clone(),
                    });
                }
                self.by_number.push(part.id.clone());
            }
        }
        if let Some(last) = parts.iter().map(|part| part.rendered_at).max() {
            self.last_rendered = Some(self.last_rendered.map_or(last, |seen| seen.max(last)));
        }
        Ok(())
    }

    /// Whether `stream` is this numbering's stream with parts appended after it, each
    /// rendering after every part numbered so far, so that numbering only the new parts
    /// gives what a fresh computation would. Entries within one lineage never change
    /// (a runner moves to a new lineage when the host's stored history does), so the
    /// same lineage and the last part still in place prove the stored prefix; the
    /// rendering positions prove nothing new renders inside it.
    fn extended_by(&self, stream: &[Counted]) -> bool {
        if self.awaiting_cut || stream.len() < self.covered {
            return false;
        }
        let tail_in_place = match &self.tail {
            None => self.covered == 0,
            Some((id, digest)) => stream
                .get(self.covered - 1)
                .is_some_and(|part| part.id == *id && part.digest == *digest),
        };
        tail_in_place
            && stream[self.covered..].iter().all(|part| {
                self.last_rendered
                    .is_none_or(|last| part.rendered_at > last)
            })
    }

    /// This numbering extended by the parts `stream` appends to it.
    fn extend(&self, stream: &[Counted]) -> Result<Self, TagError> {
        let mut next = self.clone();
        next.number(&stream[self.covered..])?;
        next.covered = stream.len();
        next.tail = stream
            .last()
            .map(|part| (part.id.clone(), part.digest.clone()));
        Ok(next)
    }

    /// Whether moving from this numbering to `other` would change what a number the
    /// model or a reader saw names: a part kept with another number, or a number
    /// that now names another part.
    pub fn renumbered_by(&self, other: &Self) -> bool {
        self.numbers.iter().any(|(id, number)| {
            other.numbers.get(id).is_some_and(|now| now != number)
                || other.part_of(*number).is_some_and(|now| now != id)
        })
    }

    pub fn basis(&self) -> &Basis {
        &self.basis
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// The checkpoint numbering starts after.
    pub fn checkpoint(&self) -> u64 {
        self.basis.checkpoint()
    }

    /// The number `mid`'s part `part` shows, or `None` for a part that does not count
    /// or is not in this numbering.
    pub fn number_of(&self, mid: &str, part: &str) -> Option<u64> {
        self.numbers.get(&PartRef::new(mid, part)).copied()
    }

    /// The part that shows `number` in this numbering, if any. A number at or below
    /// the checkpoint names a part behind the cut, which this numbering does not hold.
    pub fn part_of(&self, number: u64) -> Option<&PartRef> {
        let index = number.checked_sub(self.checkpoint())?.checked_sub(1)?;
        self.by_number.get(usize::try_from(index).ok()?)
    }

    /// The part that shows `number`, or the `unknown_tag` refusal.
    pub fn resolve(&self, number: u64) -> Result<&PartRef, TagError> {
        self.part_of(number).ok_or_else(|| TagError::UnknownTag {
            session: self.basis.session.clone(),
            number,
        })
    }

    /// The highest number shown, or the checkpoint when no part counts yet.
    pub fn highest(&self) -> u64 {
        self.checkpoint() + self.by_number.len() as u64
    }

    /// The number the next counted part rendered after every current one will show.
    pub fn next(&self) -> Result<u64, TagError> {
        self.highest()
            .checked_add(1)
            .ok_or_else(|| TagError::NumbersExhausted {
                session: self.basis.session.clone(),
            })
    }

    /// How many counted parts this numbering holds.
    pub fn len(&self) -> usize {
        self.by_number.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_number.is_empty()
    }

    /// The checkpoint a fold to `cut` stores: this checkpoint plus the counted parts
    /// stored between the current cut and `cut`. Numbering from the new cut with it
    /// gives every retained part the number it has now. Refused when `cut` is not in
    /// `stream` at or after the current cut.
    pub fn checkpoint_at(&self, stream: &[Counted], cut: &str) -> Result<u64, TagError> {
        let at = stream
            .iter()
            .enumerate()
            .skip(self.start)
            .find(|(_, part)| part.id.mid == cut)
            .map(|(at, _)| at)
            .ok_or_else(|| TagError::CutMissing {
                session: self.basis.session.clone(),
                cut: cut.to_owned(),
            })?;
        let before = stream[self.start..at]
            .iter()
            .filter(|part| tags::counts(part.kind))
            .count() as u64;
        self.checkpoint()
            .checked_add(before)
            .ok_or_else(|| TagError::NumbersExhausted {
                session: self.basis.session.clone(),
            })
    }
}

/// What [`Tagger::observe`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Observed {
    /// Nothing new: the current numbering stands.
    Unchanged,
    /// New parts were numbered after the current ones; no earlier number changed.
    Extended,
    /// The numbers were computed again from the cut. `renumbered` says whether a
    /// number the previous numbering showed now names something else, which a runner
    /// must expose only on a new lineage.
    Recomputed { renumbered: bool },
    /// The numbers would change, but a step is still running its tool calls: the
    /// current numbering stays until the next step boundary.
    Staged,
}

/// One session's numbering, kept in memory between steps. Always equal to a fresh
/// computation from the cut, except that a renumbering found while a step runs its
/// tool calls waits for the next step boundary: until then the head stays the
/// numbering the model saw, so a tool resolving a number it was given finds the part
/// the model meant.
#[derive(Debug, Default)]
pub struct Tagger {
    head: Option<Arc<Numbering>>,
    staged: bool,
}

impl Tagger {
    pub fn new() -> Self {
        Self::default()
    }

    /// Bring the numbering up to date with `stream`, every part of the lineage in
    /// storage order. Appended parts that render after the current ones extend it;
    /// anything else (another basis, a changed or reordered stored prefix, a part
    /// rendered inside the numbered history) computes it again from the cut.
    /// `at_step_boundary` is false while a step's tool calls may still run.
    pub fn observe(
        &mut self,
        basis: Basis,
        stream: &[Counted],
        at_step_boundary: bool,
    ) -> Result<Observed, TagError> {
        if let Some(head) = &self.head {
            if head.basis == basis && head.extended_by(stream) {
                self.staged = false;
                if stream.len() == head.covered {
                    return Ok(Observed::Unchanged);
                }
                let next = head.extend(stream)?;
                self.head = Some(Arc::new(next));
                return Ok(Observed::Extended);
            }
        }
        let candidate = Numbering::compute(basis, stream)?;
        let renumbered = self
            .head
            .as_ref()
            .is_some_and(|head| head.renumbered_by(&candidate));
        if renumbered && !at_step_boundary {
            self.staged = true;
            return Ok(Observed::Staged);
        }
        self.head = Some(Arc::new(candidate));
        self.staged = false;
        Ok(Observed::Recomputed { renumbered })
    }

    /// The numbering every exposure uses now.
    pub fn head(&self) -> Option<Arc<Numbering>> {
        self.head.clone()
    }

    /// Whether a renumbering waits for the next step boundary.
    pub fn staged(&self) -> bool {
        self.staged
    }
}

#[cfg(test)]
#[path = "computed/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "computed/vectors.rs"]
mod vectors;
