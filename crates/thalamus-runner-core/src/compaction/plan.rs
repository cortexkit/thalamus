use serde::{Deserialize, Serialize};

use super::contract::view::{CompactionView, TranscriptMessage, ViewRange};
pub use super::edits::Edits;
use crate::Tag;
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
    /// False for any entry whose reasoning belongs to the current user turn.
    pub completed_turn: bool,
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
    /// True only for plain text or tool-result text, never thinking, reasoning,
    /// or tool-call arguments. Host schemas decide which field carries that text.
    fn is_text(&self, part: &Part) -> bool;
    /// Whether admission must assign a ledger tag before exposing this part. A
    /// harness may carry renderable text that its ledger deliberately does not tag.
    fn requires_tag(&self, part: &Part) -> bool {
        self.is_text(part)
    }
    fn tool_pair_split(&self, transcript: &[Transcript], plan: &Plan) -> bool;
    /// True for a model-written text part that carries provider state (a signature,
    /// an item id, a phase) which travels back to the provider with its text. Such text
    /// renders exactly as stored: its tag is metadata only.
    fn carries_provider_state(&self, _part: &Part) -> bool {
        false
    }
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
pub type Tags = HashMap<String, Vec<(u32, Tag)>>;
pub type Decisions = HashMap<String, HashMap<String, bool>>;

/// Tags are added only to untouched transcript text, never to provider replacements.
pub struct PlanInput<'a, H> {
    pub transcript: &'a [Transcript],
    pub view: &'a CompactionView,
    pub previous: &'a Plan,
    pub harness: &'a H,
    pub signed_policy: SignedPolicy,
}

#[derive(Clone, Copy)]
pub struct TagPolicy<'a> {
    pub render_tags: bool,
    pub render_assistant_text_tags: bool,
    pub frozen: &'a Decisions,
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

/// Append tags for the supplied transcript suffix. Engine commits the returned
/// assistant first-render choices before exposing the updated plan to its caller.
pub(crate) fn append_tags(
    plan: &mut Plan,
    index: &Index,
    entries: &[Transcript],
    tags: &Tags,
    policy: TagPolicy<'_>,
    harness: &impl Harness,
    reusable: &mut TagEdits,
) -> Vec<(String, String, bool)> {
    let mut edits = Vec::new();
    let mut decisions = Vec::new();
    for entry in entries {
        if index.covered(entry.ordinal) {
            continue;
        }
        let rows = tags.get(&entry.mid).map(Vec::as_slice).unwrap_or_default();
        let mut row_at = 0;
        for (at, part) in entry.parts.iter().enumerate() {
            let replaced = index.edited(&entry.mid, &part.key);
            let frozen = policy
                .frozen
                .get(&entry.mid)
                .and_then(|parts| parts.get(&part.key))
                .copied();
            let assistant_allowed = entry.role != "assistant"
                || frozen.unwrap_or(
                    policy.render_assistant_text_tags && !harness.carries_provider_state(part),
                );
            while row_at < rows.len() && (rows[row_at].0 as usize) < at {
                row_at += 1;
            }
            let tag = rows
                .get(row_at)
                .filter(|row| row.0 as usize == at)
                .map(|row| row.1);
            let mut tagged = false;
            if !replaced && harness.is_text(part) && assistant_allowed {
                if let Some(tag) = tag.filter(|_| policy.render_tags) {
                    edits.push(
                        reusable
                            .entry(tag.number())
                            .or_insert_with(|| {
                                Arc::new(Edit::PrependTag {
                                    mid: entry.mid.clone(),
                                    part: part.key.clone(),
                                    text: format!("{tag} "),
                                })
                            })
                            .clone(),
                    );
                    tagged = true;
                }
            }
            if entry.role == "assistant" && !replaced && harness.is_text(part) && frozen.is_none() {
                decisions.push((entry.mid.clone(), part.key.clone(), tagged));
            }
        }
    }
    plan.edits.append_shared(edits);
    decisions
}
