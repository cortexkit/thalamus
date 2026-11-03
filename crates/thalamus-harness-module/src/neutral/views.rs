//! The views a session holds under the compaction contract (A7 and W6): the one
//! the runner renders with now, and a newer one the provider handed over that waits for
//! the next step boundary.
//!
//! Rule ids such as W5.4 or RD2 name rules of the compaction contract; the `neutral`
//! module's doc says where they are defined.
//!
//! A view is checked when it arrives (W6.4), with the view library the provider uses,
//! so both sides agree on what the model sees. It is checked again when it comes to
//! apply, because the transcript may have changed in between (a revert, a host edit);
//! a view that no longer fits is dropped and reported, and the runner keeps rendering
//! with the view it had (V6).

use cortexkit_compaction_view::render::{check_carried, plan};
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::rules::ProviderRules;
use cortexkit_role_compaction::view::{AppliedView, View, ViewRefusal};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Views {
    /// The view the runner renders with now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied: Option<View>,
    /// A newer accepted view, applied from the next step boundary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<View>,
    /// The host compaction marker for the applied view's cut: asked of the host,
    /// then seen written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marker: Option<Marker>,
    /// The session's latest model requests, oldest first: when each was rendered and
    /// under which view. The host stamps a request's reply only after the request is
    /// rendered, so a reply belongs to the latest request rendered before it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub requests: Vec<Rendered>,
    /// The view each assistant message was produced under, by message id. Some
    /// providers sign a reply's reasoning, and the signature holds only while the
    /// history before it is sent exactly as it was for that request. So the view
    /// library (`cortexkit-compaction-view`) checks a new view's edits against the
    /// history as rendered under this view.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub generated_under: BTreeMap<String, AppliedView>,
    /// Set when the session moved here from another host with its provider's first
    /// view installed before its first step ([`Views::install_moved`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moved: Option<Moved>,
}

/// How a moved session's parts are numbered. Its provider numbered the moved history
/// on the old host and gave the highest of those numbers, `checkpoint`, with its first
/// view, whose cut ends at message `through`. Parts after `through` are numbered from
/// one above `checkpoint`; the moved parts keep the numbers the runner gives them by
/// position, which no request shows, since the view cuts them.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Moved {
    pub through: String,
    pub checkpoint: u64,
}

/// Why a moved session's first view wasn't installed.
#[derive(Clone, Debug, PartialEq)]
pub enum InstallRefusal {
    /// The session already has a view, so it isn't a newly moved session.
    HasView,
    /// The view has no cut, so it wouldn't cover the moved history.
    NoCut,
    /// The view doesn't apply to the session's transcript, as `session.apply_view`
    /// would refuse it.
    Refused(ViewRefusal),
    /// The session's compaction state couldn't be read or written.
    Store(String),
}

/// One model request as rendered: when, by the host's clock, under which view (none
/// before the first view applies), and which part numbers it showed the model.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Rendered {
    pub at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view: Option<AppliedView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shown: Option<Shown>,
}

/// The part numbers one model request showed the model: those of the numbered parts its
/// plan kept, and every number above `beyond`, which the host gives the messages newer
/// than the plan covers. A reply's output references resolve only to numbers its own
/// request showed (llm-runner `output_refs`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Shown {
    /// Inclusive ranges of kept numbers, ascending and apart.
    pub ranges: Vec<(u64, u64)>,
    pub beyond: u64,
}

impl Shown {
    /// The shown set of the numbers `kept` (any order) and every number above `beyond`.
    pub fn new(mut kept: Vec<u64>, beyond: u64) -> Self {
        kept.sort_unstable();
        kept.dedup();
        let mut ranges: Vec<(u64, u64)> = Vec::new();
        for number in kept {
            match ranges.last_mut() {
                Some((_, end)) if *end + 1 == number => *end = number,
                _ => ranges.push((number, number)),
            }
        }
        Self { ranges, beyond }
    }

    pub fn contains(&self, number: u64) -> bool {
        number > self.beyond
            || self
                .ranges
                .binary_search_by(|(start, end)| {
                    if *end < number {
                        std::cmp::Ordering::Less
                    } else if *start > number {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Equal
                    }
                })
                .is_ok()
    }
}

/// A compaction marker the runner asked its host to write at a view's cut. The
/// host appends it at the session's tail; the runner records which cut it stands for and
/// the numbering checkpoint stored with it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Marker {
    /// The view whose cut it was asked for.
    pub version: u64,
    /// The id of the last message that cut leaves out.
    pub through: String,
    /// The id the runner chose for the host's marker message.
    pub id: String,
    /// The highest number before the first entry the cut keeps.
    pub checkpoint: u64,
    /// When the runner last asked the host for it, in milliseconds since the Unix epoch.
    #[serde(default)]
    pub asked_at_ms: u64,
    /// The host's marker message has been seen in the session's transcript.
    #[serde(default)]
    pub written: bool,
}

impl Views {
    /// The applied view's name, as notices and Setup report it.
    pub fn applied_name(&self) -> Option<AppliedView> {
        self.applied.as_ref().map(View::applied)
    }

    /// Check a view the provider handed over (`session.apply_view`) against the
    /// session's `entries` and `rules`, and keep it for the next step boundary. A refused
    /// view changes nothing.
    pub fn accept(
        &mut self,
        view: View,
        entries: &[Entry],
        rules: &ProviderRules,
    ) -> Result<(), ViewRefusal> {
        if !view.verify() {
            return Err(ViewRefusal::BadChecksum);
        }
        let latest = self
            .pending
            .as_ref()
            .or(self.applied.as_ref())
            .map_or(0, |view| view.version);
        if view.version <= latest {
            return Err(ViewRefusal::StaleVersion {
                version: view.version,
                latest,
            });
        }
        check_carried(self.applied.as_ref(), &view)?;
        fits(&view, entries, rules)?;
        self.pending = Some(view);
        Ok(())
    }

    /// Install `view`, the first view of a session moved here from another host, before
    /// its first step: checked as `session.apply_view` checks a view (against no earlier
    /// view, since it is the session's first), then applied at once, with the numbering
    /// `checkpoint` its provider gave.
    pub fn install_moved(
        &mut self,
        view: View,
        checkpoint: u64,
        entries: &[Entry],
        rules: &ProviderRules,
    ) -> Result<(), InstallRefusal> {
        if self.applied.is_some() || self.pending.is_some() || self.moved.is_some() {
            return Err(InstallRefusal::HasView);
        }
        let through = cut_through(&view).ok_or(InstallRefusal::NoCut)?.clone();
        self.accept(view, entries, rules)
            .map_err(InstallRefusal::Refused)?;
        if let Some((_, refusal)) = self.at_step_boundary(entries, rules) {
            return Err(InstallRefusal::Refused(refusal));
        }
        self.moved = Some(Moved {
            through,
            checkpoint,
        });
        Ok(())
    }

    /// At a step boundary, start rendering with the pending view if it still fits the
    /// transcript. A pending view that no longer fits is dropped, and its refusal is
    /// returned for the next notice (`view_refused`); the applied view stays.
    pub fn at_step_boundary(
        &mut self,
        entries: &[Entry],
        rules: &ProviderRules,
    ) -> Option<(u64, ViewRefusal)> {
        let pending = self.pending.take()?;
        match fits(&pending, entries, rules) {
            Ok(()) => {
                self.applied = Some(pending);
                None
            }
            Err(refusal) => Some((pending.version, refusal)),
        }
    }
}

/// The id of the last message `view`'s cut leaves out, if it has one.
pub fn cut_through(view: &View) -> Option<&String> {
    view.edits.iter().find_map(|edit| match &edit.op {
        cortexkit_role_compaction::view::EditOp::Cut { through } => Some(through),
        _ => None,
    })
}

/// Whether `view`'s edits apply to `entries` (their shape: every message, part, anchor
/// and field they name) and keep the provider rules.
fn fits(view: &View, entries: &[Entry], rules: &ProviderRules) -> Result<(), ViewRefusal> {
    plan(entries, &view.edits)?;
    cortexkit_compaction_view::rules::check(entries, &view.edits, rules).map_err(ViewRefusal::Rule)
}

#[cfg(test)]
mod tests;
