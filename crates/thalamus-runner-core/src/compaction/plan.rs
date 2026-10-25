use serde::{Deserialize, Serialize};

use super::contract::view::{CompactionView, TranscriptMessage, ViewRange};
pub use super::edits::Edits;
use crate::computed::{self, Content, Numbering};
use cortexkit_role_llm_runner::tags::{self, PartKind};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Host bytes are opaque. Only the harness interprets text and provider state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Part {
    pub key: String,
    pub bytes: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Transcript {
    pub ordinal: u64,
    pub mid: String,
    pub role: String,
    pub parts: Vec<Part>,
    /// False for any entry whose reasoning belongs to the current user turn. A turn
    /// completes when the next run starts (or, on a host that can tell, when its run has
    /// settled); a steer, a delivered notice or a tool result continues the running run,
    /// so none of them completes the turn before it.
    pub completed_turn: bool,
    /// The provider still needs this completed entry's signed reasoning exactly as it
    /// was sent: the request carries the entry's tool calls forward (a run that ended
    /// mid tool call, followed by a new prompt), and the runner does not know the
    /// provider to accept that reasoning stripped there. The turn has completed, so the
    /// view can no longer wait: a plan that would keep the message but not this
    /// reasoning (the view drops it, or its prefix changes and it would be stripped) is
    /// refused. A plan that replaces the whole message is not affected.
    pub keep_signed: bool,
    /// Whether the run that wrote this entry rendered tags. Decides whether the
    /// model's text in it is cleaned of tag notation on every exposure, whatever the
    /// current run renders.
    pub tag_rendered: bool,
}

impl Transcript {
    pub fn contract_message(&self) -> TranscriptMessage {
        TranscriptMessage::new(
            self.ordinal,
            &self.mid,
            self.parts.iter().map(|p| p.key.clone()).collect(),
            serde_json::Value::Null,
        )
    }
}

/// A harness translates these operations without decoding replacement bytes in core.
/// Part keys remain stable even when preceding parts are removed.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Edit {
    ReplaceRange {
        from: u64,
        to: u64,
        bytes: String,
    },
    PrependTag {
        mid: String,
        part: String,
        text: String,
    },
    RemovePart {
        mid: String,
        part: String,
    },
    ReplaceText {
        mid: String,
        part: String,
        text: String,
    },
    ReplacePart {
        mid: String,
        part: String,
        bytes: String,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub edits: Edits,
}

/// Host-specific structure and provider rules are predicates, never guessed by core.
pub trait Harness {
    /// Host callbacks can observe a signed tool response before its next durable
    /// transcript admission. A changed prefix must respect that dependency too.
    fn unwritten_prefix_binding(&self) -> bool {
        false
    }
    fn check_plan(&self, transcript: &[Transcript], plan: &Plan) -> Result<(), &'static str> {
        if self.tool_pair_split(transcript, plan) {
            return Err("tool_pair_split");
        }
        if self.role_order_broken(transcript, plan) {
            return Err("role_order");
        }
        if self.provider_constraint_broken(transcript, plan) {
            return Err("provider_constraint");
        }
        Ok(())
    }
    fn is_signed_reasoning(&self, part: &Part) -> bool;
    /// What the part holds in the contract's terms: its text for user text, the
    /// model's text and a tool result's text, and otherwise the contract kind it maps
    /// to. Host schemas decide which field carries the text. The same answer feeds the
    /// numbering, so a runner builds its numbering stream from this very function.
    fn content(&self, entry: &Transcript, part: &Part) -> Content;
    fn tool_pair_split(&self, transcript: &[Transcript], plan: &Plan) -> bool;
    fn role_order_broken(&self, _transcript: &[Transcript], _plan: &Plan) -> bool {
        false
    }
    fn provider_constraint_broken(&self, _transcript: &[Transcript], _plan: &Plan) -> bool {
        false
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SignedPolicy {
    StripCompletedOrDefer,
    Refuse,
    /// A prefix-bound provider cannot validate this thinking configuration.
    /// Removed reasoning is harmless; changing the prefix of kept reasoning is not.
    RefuseKept,
    /// The model server validates prefix bindings itself. Keep signed bytes intact;
    /// only a ceiling pause may change the prefix during an unfinished tool loop.
    KeepCompletedDeferCurrent {
        at_ceiling: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlanOutcome {
    Ready { plan: Plan, companion: bool },
    Deferred,
    Refused(&'static str),
}

/// An ordinal is an address in a complete, contiguous lineage, not a search key.
pub fn entry_at(transcript: &[Transcript], ordinal: u64) -> Option<&Transcript> {
    let first = transcript.first()?.ordinal;
    let at = usize::try_from(ordinal.checked_sub(first)?).ok()?;
    transcript.get(at).filter(|entry| entry.ordinal == ordinal)
}

fn target(edit: &Edit, positions: &HashMap<&str, (u64, &[Part])>) -> Option<(u64, usize)> {
    match edit {
        Edit::ReplaceRange { from, .. } => Some((*from, 0)),
        Edit::PrependTag { mid, part, .. }
        | Edit::RemovePart { mid, part }
        | Edit::ReplaceText { mid, part, .. }
        | Edit::ReplacePart { mid, part, .. } => {
            let (ordinal, parts) = positions.get(mid.as_str())?;
            Some((*ordinal, parts.iter().position(|p| p.key == *part)?))
        }
    }
}

/// Only non-tag operations affect eligibility. Prefix checks and tail tagging
/// reuse this index instead of scanning thousands of edits for every host part.
#[derive(Default)]
pub(crate) struct Index {
    parts: HashMap<String, HashMap<String, bool>>,
    ranges: Vec<(u64, u64)>,
}
impl Index {
    pub fn new(plan: &Plan) -> Self {
        let mut out = Self::default();
        for edit in &plan.edits {
            match edit {
                Edit::ReplaceRange { from, to, .. } if from < to => out.ranges.push((*from, *to)),
                Edit::RemovePart { mid, part } => {
                    out.parts
                        .entry(mid.clone())
                        .or_default()
                        .insert(part.clone(), true);
                }
                Edit::ReplacePart { mid, part, .. } | Edit::ReplaceText { mid, part, .. } => {
                    out.parts
                        .entry(mid.clone())
                        .or_default()
                        .entry(part.clone())
                        .or_insert(false);
                }
                _ => {}
            }
        }
        out.ranges.sort_unstable();
        out
    }
    pub fn covered(&self, ordinal: u64) -> bool {
        let at = self.ranges.partition_point(|(from, _)| *from <= ordinal);
        at > 0 && ordinal < self.ranges[at - 1].1
    }
    pub fn edited(&self, mid: &str, part: &str) -> bool {
        self.parts
            .get(mid)
            .is_some_and(|parts| parts.contains_key(part))
    }
    pub fn dropped(&self, mid: &str, part: &str) -> bool {
        self.parts
            .get(mid)
            .and_then(|p| p.get(part))
            .copied()
            .unwrap_or(false)
    }
}

pub(crate) type TagEdits = HashMap<u64, Arc<Edit>>;

/// Tags are added only to untouched transcript text, never to provider replacements.
pub struct PlanInput<'a, H> {
    pub transcript: &'a [Transcript],
    pub view: &'a CompactionView,
    pub previous: &'a Plan,
    pub harness: &'a H,
    pub signed_policy: SignedPolicy,
}

/// How a step shows tag numbers.
#[derive(Clone, Copy, Debug)]
pub enum TagRender<'a> {
    /// The session's plan renders no tags: no part shows a number. The model's text a
    /// tag-rendering run wrote is still shown cleaned.
    Off,
    /// The runner renders every counted part with its number from this numbering.
    Render(&'a Numbering),
    /// The runner's own admission already put these numbers into the bytes it
    /// forwards; the step only renders the placeholders of dropped counted parts.
    Frozen(&'a Numbering),
}

impl<'a> TagRender<'a> {
    pub fn numbering(self) -> Option<&'a Numbering> {
        match self {
            Self::Off => None,
            Self::Render(numbering) | Self::Frozen(numbering) => Some(numbering),
        }
    }
}

pub fn build(input: PlanInput<'_, impl Harness>) -> PlanOutcome {
    let PlanInput {
        transcript,
        view,
        previous,
        harness,
        signed_policy,
    } = input;
    let mut plan = preferred_plan(view);
    if let Err(reason) = harness.check_plan(transcript, &plan) {
        return PlanOutcome::Refused(reason);
    }
    if harness.unwritten_prefix_binding() && plan != *previous {
        match signed_policy {
            SignedPolicy::KeepCompletedDeferCurrent { at_ceiling: true } => {}
            SignedPolicy::Refuse | SignedPolicy::RefuseKept => {
                return PlanOutcome::Refused("provider_constraint")
            }
            _ => return PlanOutcome::Deferred,
        }
    }
    let signed: Vec<_> = transcript
        .iter()
        .flat_map(|entry| {
            entry
                .parts
                .iter()
                .enumerate()
                .filter_map(move |(at, part)| {
                    harness
                        .is_signed_reasoning(part)
                        .then_some((entry, at, part))
                })
        })
        .collect();
    // Without provider-bound reasoning there is no prefix dependency to compare.
    // Most histories therefore need neither a reverse part index nor edit hashes.
    if signed.is_empty() {
        return PlanOutcome::Ready {
            plan,
            companion: false,
        };
    }
    let positions: HashMap<_, _> = transcript
        .iter()
        .map(|entry| (entry.mid.as_str(), (entry.ordinal, entry.parts.as_slice())))
        .collect();
    let old: HashSet<_> = previous
        .edits
        .iter()
        .filter(|e| !matches!(e, Edit::PrependTag { .. }))
        .collect();
    let new: HashSet<_> = plan.edits.iter().collect();
    // Restoring a previous replacement also changes the reasoning prefix. Compare
    // both directions, with hashed membership rather than quadratic edit scans.
    let first = old
        .symmetric_difference(&new)
        .filter_map(|e| target(e, &positions))
        .min();
    let index = Index::new(&plan);
    let mut stripped = HashSet::new();
    if let Some(first) = first {
        for (entry, at, part) in signed {
            if (entry.ordinal, at) < first {
                continue;
            }
            if signed_policy == SignedPolicy::RefuseKept {
                if !index.covered(entry.ordinal) && !index.dropped(&entry.mid, &part.key) {
                    return PlanOutcome::Refused("provider_constraint");
                }
                continue;
            }
            if let SignedPolicy::KeepCompletedDeferCurrent { at_ceiling } = signed_policy {
                // A signed part removed by this replacement plan will not be
                // forwarded, so its original prompt prefix needs no protection.
                if index.covered(entry.ordinal) || index.dropped(&entry.mid, &part.key) {
                    continue;
                }
                if !entry.completed_turn && !at_ceiling {
                    return PlanOutcome::Deferred;
                }
                continue;
            }
            if !entry.completed_turn {
                return if signed_policy == SignedPolicy::Refuse {
                    PlanOutcome::Refused("provider_constraint")
                } else {
                    PlanOutcome::Deferred
                };
            }
            // A view that replaces the whole entry removes its reasoning together with
            // the tool call and result that needed it: the original entry is not
            // forwarded at all. If the message stays, its reasoning would go without it,
            // either dropped by the view or stripped because its prefix changed, and the
            // provider is not known to accept that. The deferral is over, so refuse.
            if entry.keep_signed && !index.covered(entry.ordinal) {
                return PlanOutcome::Refused("provider_constraint");
            }
            if !index.covered(entry.ordinal) && !index.dropped(&entry.mid, &part.key) {
                stripped.insert((entry.mid.clone(), part.key.clone()));
            }
        }
    }
    if !stripped.is_empty() && signed_policy == SignedPolicy::Refuse {
        return PlanOutcome::Refused("provider_constraint");
    }
    let companion = !stripped.is_empty();
    apply_strips(&mut plan, &stripped);
    PlanOutcome::Ready { plan, companion }
}

/// Remove edits targeting stripped reasoning, then append removals sorted by
/// message id and part key. Reopen uses that same order to reconstruct identical
/// model-facing bytes without persisting a second copy of the full plan.
pub(crate) fn apply_strips(plan: &mut Plan, strips: &HashSet<(String, String)>) {
    if strips.is_empty() {
        return;
    }
    plan.edits.retain(|edit| match edit {
        Edit::ReplacePart { mid, part, .. }
        | Edit::ReplaceText { mid, part, .. }
        | Edit::RemovePart { mid, part }
        | Edit::PrependTag { mid, part, .. } => !strips.contains(&(mid.clone(), part.clone())),
        _ => true,
    });
    let mut ordered: Vec<_> = strips.iter().collect();
    ordered.sort_unstable();
    for (mid, part) in ordered {
        plan.edits.push(Edit::RemovePart {
            mid: mid.clone(),
            part: part.clone(),
        });
    }
}

pub fn preferred_plan(view: &CompactionView) -> Plan {
    let mut plan = Plan::default();
    for range in &view.ranges {
        if let ViewRange::Replace { from, to, bytes } = range {
            plan.edits.push(Edit::ReplaceRange {
                from: *from,
                to: *to,
                bytes: bytes.clone(),
            });
        }
    }
    for edit in view.edits() {
        plan.edits.push(if edit.drop {
            Edit::RemovePart {
                mid: edit.mid.clone(),
                part: edit.part.clone(),
            }
        } else {
            Edit::ReplacePart {
                mid: edit.mid.clone(),
                part: edit.part.clone(),
                bytes: edit.bytes.clone().expect("validated part edit"),
            }
        });
    }
    plan
}

/// The text a part's [`Content`] carries as stored, before cleaning.
fn raw_text(content: &Content) -> Option<&str> {
    match content {
        Content::UserText(text) | Content::AssistantText(text) | Content::ToolResultText(text) => {
            Some(text)
        }
        Content::ToolResultImageOnly | Content::ToolResultMediaOnly | Content::Other(_) => None,
    }
}

/// A counted part the numbering does not hold: the runner has not brought the
/// numbering up to date with this transcript, and rendering now would show the model a
/// part without its number.
pub(crate) const NUMBERING_NOT_READY: &str = "tag_numbering_not_ready";

/// Render the supplied transcript suffix's parts: each counted part with its number,
/// and the model's text cleaned when a tag-rendering run wrote it. Parts a view
/// replaced or edited are left to the view. A counted part renders
/// `render_counted_text`: a bare prefix edit when the stored text needs no change, so
/// the host's bytes stay untouched, else the whole cleaned and prefixed text. A
/// counted tool result without non-empty text renders the contract's image label when all
/// media are images, or its media label when any media are not images.
pub(crate) fn append_tags(
    plan: &mut Plan,
    index: &Index,
    entries: &[Transcript],
    numbering: Option<&Numbering>,
    harness: &impl Harness,
    reusable: &mut TagEdits,
) -> Result<(), &'static str> {
    let mut edits = Vec::new();
    for entry in entries {
        if index.covered(entry.ordinal) {
            continue;
        }
        let writer = computed::writer(entry.tag_rendered);
        for part in &entry.parts {
            if index.edited(&entry.mid, &part.key) {
                continue;
            }
            let content = harness.content(entry, part);
            let raw = raw_text(&content).map(str::to_owned);
            let classified = computed::classify(content, writer);
            let counted = tags::counts(classified.kind);
            let number = match numbering {
                Some(numbering) if counted => Some(
                    numbering
                        .number_of(&entry.mid, &part.key)
                        .ok_or(NUMBERING_NOT_READY)?,
                ),
                _ => None,
            };
            let edit = |text: String| {
                Arc::new(Edit::ReplaceText {
                    mid: entry.mid.clone(),
                    part: part.key.clone(),
                    text,
                })
            };
            match (number, classified.exposed) {
                (Some(number), _) if classified.kind == PartKind::ToolResultImageOnly => {
                    edits.push(
                        reusable
                            .entry(number)
                            .or_insert_with(|| edit(tags::image_label(number)))
                            .clone(),
                    );
                }
                (Some(number), _) if classified.kind == PartKind::ToolResultMediaOnly => {
                    edits.push(
                        reusable
                            .entry(number)
                            .or_insert_with(|| edit(tags::media_label(number)))
                            .clone(),
                    );
                }
                (Some(number), Some(exposed)) => {
                    let unchanged = raw.as_deref() == Some(exposed.as_str())
                        && tags::strip_leading_tag_notation(&exposed) == exposed;
                    edits.push(
                        reusable
                            .entry(number)
                            .or_insert_with(|| {
                                if unchanged {
                                    Arc::new(Edit::PrependTag {
                                        mid: entry.mid.clone(),
                                        part: part.key.clone(),
                                        text: tags::render_counted_text(number, ""),
                                    })
                                } else {
                                    edit(tags::render_counted_text(number, &exposed))
                                }
                            })
                            .clone(),
                    );
                }
                (None, Some(exposed)) if raw.as_deref() != Some(exposed.as_str()) => {
                    edits.push(edit(exposed));
                }
                _ => {}
            }
        }
    }
    plan.edits.append_shared(edits);
    Ok(())
}

/// Render a dropped counted part as its placeholder, `[dropped §N§]`, in place of
/// removing it: the part keeps its number and its place, and a dropped tool result
/// keeps its call pairing, since only its text is replaced. Removals of parts that do
/// not count (signed reasoning a strip removed, an attachment) stay removals.
pub(crate) fn render_drops(
    plan: &mut Plan,
    transcript: &[Transcript],
    numbering: &Numbering,
    harness: &impl Harness,
) {
    let entries: HashMap<&str, &Transcript> = transcript
        .iter()
        .map(|entry| (entry.mid.as_str(), entry))
        .collect();
    let rendered: Vec<Edit> = plan
        .edits
        .iter()
        .map(|edit| {
            let Edit::RemovePart { mid, part } = edit else {
                return edit.clone();
            };
            let number = entries.get(mid.as_str()).and_then(|entry| {
                let stored = entry.parts.iter().find(|p| p.key == *part)?;
                let classified = computed::classify(
                    harness.content(entry, stored),
                    computed::writer(entry.tag_rendered),
                );
                tags::counts(classified.kind)
                    .then(|| numbering.number_of(mid, part))
                    .flatten()
            });
            match number {
                Some(number) => Edit::ReplaceText {
                    mid: mid.clone(),
                    part: part.clone(),
                    text: tags::dropped_placeholder(number),
                },
                None => edit.clone(),
            }
        })
        .collect();
    plan.edits = rendered.into();
}
