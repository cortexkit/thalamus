//! The render plan a host extension renders a step from (contract W6.3): the view
//! library's plan over the session's numbered entries, plus what the extension needs to
//! apply it to its own host messages without knowing how they map to contract parts.
//!
//! Rule ids such as W5.4 or RD2 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.
//!
//! The OpenCode plugin (`shim/plan.mjs`) and the Pi extension render from it. The
//! library's plan lists only the parts a kept message keeps, so the extension can't tell
//! a contract part the view dropped from a host part that isn't a contract part (a step
//! marker, an empty separator), which must stay. `drop` names the dropped ones.

use std::collections::BTreeMap;

use crate::runner::signed_floor::{self, Floor};
use cortexkit_compaction_view::render::{plan, plan_at, plan_view, plan_view_at, PlanItem};
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::rules::ProviderRules;
use cortexkit_role_compaction::view::{View, ViewRefusal};
use serde::Serialize;

use super::session::mapped::PartSizes;
use super::views::{planning_view, strips_new_signed, WindowBase};

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct HostPlan {
    /// The library's plan items, in render order.
    pub items: Vec<PlanItem>,
    /// By message id, the contract parts of a kept message the view leaves out.
    pub drop: BTreeMap<String, Vec<String>>,
    /// The newest entry the plan covers. Host messages up to it that no item names are
    /// left out; newer ones are rendered as they are, numbered after `last_tag`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub through: Option<String>,
    /// The highest number any covered part has, kept or not, or the marker's checkpoint
    /// when none has one.
    pub last_tag: u64,
    /// The replies numbered above this keep their own section signs
    /// ([`super::reply_text::Replies`]); left out when none does.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signs_above: Option<u64>,
}

impl HostPlan {
    /// The part numbers a request rendered from this plan shows the model: those of the
    /// parts its entries keep, by their numbers on `entries`, and every number above
    /// `last_tag`, which the host gives messages newer than the plan covers.
    pub fn shown(&self, entries: &[Entry]) -> super::views::Shown {
        let by_mid: BTreeMap<&str, &Entry> = entries
            .iter()
            .map(|entry| (entry.mid.as_str(), entry))
            .collect();
        let mut kept = Vec::new();
        for item in &self.items {
            let PlanItem::Entry { mid, parts, .. } = item else {
                continue;
            };
            let Some(entry) = by_mid.get(mid.as_str()) else {
                continue;
            };
            for part in parts {
                if let Some(tag) = entry
                    .parts
                    .iter()
                    .find(|numbered| numbered.id == part.id)
                    .and_then(|numbered| numbered.tag)
                {
                    kept.push(tag);
                }
            }
        }
        super::views::Shown::new(kept, self.last_tag)
    }
}

/// An estimate, in tokens, of the history a request rendered from `view` sends: the
/// texts the view inserts, the parts each entry it keeps keeps, and every entry newer
/// than the plan covers, at four bytes a token. A view that no longer fits is left out,
/// as the step leaves it out. `window` says how `entries` were read, and `rules` are the
/// session's provider rules ([`host_plan`]).
pub fn rendered_tokens(
    entries: &[Entry],
    view: Option<&View>,
    window: Option<&WindowBase>,
    rules: &ProviderRules,
    floor: Option<&Floor>,
) -> u64 {
    rendered_tokens_sized(entries, view, window, rules, None, floor)
}

/// [`rendered_tokens`], reusing encoded part sizes when `sizes` belongs to `entries`.
pub fn rendered_tokens_sized(
    entries: &[Entry],
    view: Option<&View>,
    window: Option<&WindowBase>,
    rules: &ProviderRules,
    sizes: Option<&PartSizes>,
    floor: Option<&Floor>,
) -> u64 {
    // The plan version only decides which rides render, and the estimate counts each
    // kept part whole, rides included, so any version gives the same estimate.
    let version = crate::neutral::reply_text::PLAN_VERSION;
    let Ok(plan) = host_plan(entries, view, version, window, rules, floor)
        .or_else(|_| host_plan(entries, None, version, window, rules, floor))
    else {
        return 0;
    };
    plan_tokens_sized(entries, &plan, sizes)
}

/// Count the tokens of the request rendered from `plan`. Reuse encoded part sizes
/// when `sizes` belongs to `entries`; otherwise encode the parts to count them.
fn plan_tokens_sized(entries: &[Entry], plan: &HostPlan, sizes: Option<&PartSizes>) -> u64 {
    request_tokens_sized(entries, plan, sizes, NoteSize::default())
}

/// The request's note text, and the JSON-encoded turn-note text already counted in
/// its history. Only live notes are added back, in UTF-8 bytes, after removing that
/// historical copy. Delivery metadata and text appended to ordinary tool results
/// stay counted.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoteSize {
    pub bytes: usize,
    /// Persistent plan notes, including tool-removal sentences, but not cleared
    /// turn reminders. Notices report these separately from the system text.
    pub persistent_bytes: usize,
    pub history_bytes: usize,
}

/// The history estimate plus the notes this request renders, at four bytes a token.
pub fn request_tokens_sized(
    entries: &[Entry],
    plan: &HostPlan,
    sizes: Option<&PartSizes>,
    notes: NoteSize,
) -> u64 {
    let bytes = history_bytes(entries, plan, sizes, true, &|_| true)
        .saturating_sub(notes.history_bytes)
        .saturating_add(notes.bytes);
    u64::try_from(bytes / 4).unwrap_or(u64::MAX)
}

/// How much of [`request_tokens_sized`]'s estimate the entries `wanted` picks make up, in
/// tokens: what the same request would be smaller by without them, under the same plan.
pub fn entries_tokens_sized(
    entries: &[Entry],
    plan: &HostPlan,
    sizes: Option<&PartSizes>,
    wanted: &dyn Fn(&Entry) -> bool,
) -> u64 {
    u64::try_from(history_bytes(entries, plan, sizes, false, wanted) / 4).unwrap_or(u64::MAX)
}

/// The bytes a request's history takes for the entries `wanted` picks: the parts the plan
/// keeps of each entry it lists, and every part of an entry newer than the plan covers.
/// With `inserts`, also what the plan inserts, which belongs to no entry.
fn history_bytes(
    entries: &[Entry],
    plan: &HostPlan,
    sizes: Option<&PartSizes>,
    inserts: bool,
    wanted: &dyn Fn(&Entry) -> bool,
) -> usize {
    let sizes = sizes.filter(|sizes| sizes.cover(entries));
    // Each part's size: the entry's index among `entries` and the part's among its parts.
    let part = |index: usize, at: usize| match sizes {
        Some(sizes) => sizes.of(index)[at],
        None => encoded(&entries[index].parts[at]),
    };
    let by_mid: BTreeMap<&str, usize> = entries
        .iter()
        .enumerate()
        .map(|(index, entry)| (entry.mid.as_str(), index))
        .collect();
    let mut bytes = 0usize;
    for item in &plan.items {
        match item {
            PlanItem::Insert { texts, images, .. } => {
                if inserts {
                    bytes += texts.iter().map(String::len).sum::<usize>();
                    bytes += images.iter().map(encoded).sum::<usize>();
                }
            }
            PlanItem::Entry { mid, parts, .. } => {
                let Some(&index) = by_mid.get(mid.as_str()) else {
                    continue;
                };
                if !wanted(&entries[index]) {
                    continue;
                }
                bytes += entries[index]
                    .parts
                    .iter()
                    .enumerate()
                    .filter(|(_, part)| parts.iter().any(|kept| kept.id == part.id))
                    .map(|(at, _)| part(index, at))
                    .sum::<usize>();
            }
        }
    }
    let covered = plan
        .through
        .as_deref()
        .and_then(|through| by_mid.get(through))
        .map(|&index| entries[index].ordinal);
    bytes += entries
        .iter()
        .enumerate()
        .filter(|(_, entry)| covered.is_none_or(|through| entry.ordinal > through))
        .filter(|(_, entry)| wanted(entry))
        .filter(|(_, entry)| {
            !plan
                .items
                .iter()
                .any(|item| matches!(item, PlanItem::Entry { mid, .. } if *mid == entry.mid))
        })
        // A JSON array of the parts: its brackets, each part, and a comma between two.
        .map(|(index, entry)| match sizes {
            _ if entry.parts.iter().any(|part| part.omitted) => {
                let mut kept = entry
                    .parts
                    .iter()
                    .enumerate()
                    .filter(|(_, part)| !part.omitted);
                kept.next().map_or(0, |(at, _)| {
                    2 + part(index, at) + kept.map(|(at, _)| 1 + part(index, at)).sum::<usize>()
                })
            }
            Some(_) => {
                let count = entry.parts.len();
                2 + count.saturating_sub(1) + (0..count).map(|at| part(index, at)).sum::<usize>()
            }
            None => encoded(&entry.parts),
        })
        .sum::<usize>();
    bytes
}

/// A value's size, JSON-encoded, in bytes: counted as it is written, without keeping the
/// encoding.
pub(crate) fn encoded<T: Serialize + ?Sized>(value: &T) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value).map_or(0, |()| count.0)
}

/// The plan for `entries`, with `view` applied, or as they are when the session has no
/// view yet. `entries` are the whole transcript when `window` is `None`, else the window
/// after its base's cut, numbered above its checkpoint ([`super::views::window_edits`]).
///
/// `plan_version` is the view library's plan version the view was first rendered under
/// ([`super::views::Views::applied_plan_version`]). Each tool part lists the sends that
/// ride its result under that version's rules, so a view keeps rendering its rides as
/// its first request did.
///
/// A view is planned from its edits alone, as it always was, so the bytes of requests it
/// has already gone out in never change. The one exception is a view that says
/// `new_signed: "strip"` ([`super::views::strips_new_signed`]) when its edits invalidate a
/// signed part under `rules`, the session's provider rules: then the library's view-aware
/// planning leaves out the invalidated parts newer than the view's `built_through`, so the
/// request carries no signature the model provider would reject. It does so the same way at
/// every step, while the view stays applied. Where that planning can't leave them all out
/// (the anchor is gone, or a part is older than it), the view is refused with the library's
/// reason: rendering it from its edits would send a signature the model provider rejects,
/// so the caller drops it and the provider builds another. A view that passed this check
/// when it arrived shouldn't get here, because a revert that removes its anchor also
/// removes every part newer than the anchor.
///
/// `floor` is the session's signed floor ([`crate::runner::signed_floor`]). Under `rules`
/// that bind signed reasoning, the plan also leaves out every signed part at or before it:
/// the view library's own `Drop` of each, planned after the view's edits, as
/// [`crate::runner::signed_floor::drop_edits`] builds them. They exist only in this plan:
/// the view, its checksum and its acceptance check never see them, and a view is never
/// refused because of them.
pub fn host_plan(
    entries: &[Entry],
    view: Option<&View>,
    plan_version: u32,
    window: Option<&WindowBase>,
    rules: &ProviderRules,
    floor: Option<&Floor>,
) -> Result<HostPlan, ViewRefusal> {
    let checkpoint = window.map_or(0, |base| base.checkpoint);
    let mut edits = match view {
        Some(view) => super::views::window_edits(view, entries, window)
            .map_err(|mid| ViewRefusal::UnknownMessage { mid })?,
        None => std::borrow::Cow::Borrowed(&[][..]),
    };
    let checked = signed_floor::check_floor(floor);
    if let Some(floor) = floor {
        let drops = signed_floor::drop_edits(
            entries,
            &floor.through_mid,
            &edits,
            floor.signed_parts.is_some(),
        );
        edits.to_mut().extend(drops);
    }
    let items = {
        let _span = super::session::timing::span("plan/library");
        let planned = match plan_at(plan_version, entries, &edits) {
            Some(planned) => planned?,
            // A version this library doesn't render, written by a newer build before a
            // rollback: the library's own rules are the nearest it has.
            None => plan(entries, &edits)?,
        };
        match view.filter(|view| strips_new_signed(view)) {
            // Most steps invalidate no signed part: the edits' own plan is the plan.
            Some(view)
                if !cortexkit_compaction_view::rules::invalid_signed_parts_at(
                    plan_version,
                    entries,
                    &edits,
                    rules,
                    checked,
                )
                .unwrap_or_else(|| {
                    cortexkit_compaction_view::rules::invalid_signed_parts(
                        entries, &edits, rules, checked,
                    )
                })
                .is_empty() =>
            {
                let planning = planning_view(view, edits);
                let stripped = plan_view_at(plan_version, entries, &planning, rules, checked)
                    .unwrap_or_else(|| plan_view(entries, &planning, rules, checked));
                stripped?.items
            }
            _ => planned.items,
        }
    };
    let by_mid: BTreeMap<&str, &Entry> = entries
        .iter()
        .map(|entry| (entry.mid.as_str(), entry))
        .collect();
    let mut drop = BTreeMap::new();
    for item in &items {
        let PlanItem::Entry { mid, parts, .. } = item else {
            continue;
        };
        let Some(entry) = by_mid.get(mid.as_str()) else {
            continue;
        };
        let dropped: Vec<String> = entry
            .parts
            .iter()
            .filter(|part| !part.omitted)
            .filter(|part| !parts.iter().any(|kept| kept.id == part.id))
            .map(|part| part.id.clone())
            .collect();
        if !dropped.is_empty() {
            drop.insert(mid.clone(), dropped);
        }
    }
    let last_tag = entries
        .iter()
        .flat_map(|entry| entry.parts.iter().filter_map(|part| part.tag))
        .max()
        .unwrap_or(checkpoint);
    Ok(HostPlan {
        items,
        drop,
        through: entries.last().map(|entry| entry.mid.clone()),
        last_tag,
        signs_above: None,
    })
}

#[cfg(test)]
mod tests;
