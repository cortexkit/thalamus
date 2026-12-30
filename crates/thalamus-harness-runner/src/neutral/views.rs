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
//! with the view it had (V6). Both checks include rule PR6: a view that removes the turn
//! the request ends on would leave the request ending on the model's own reply, which
//! providers refuse, so it is refused as `final_turn_removed`.
//!
//! A long session is read as a window: the entries after the applied view's cut
//! ([`WindowBase`]), which are all a request renders. So a step's work follows what the
//! view keeps, not the session's whole history. A view whose edits name a message
//! before the window is checked over the whole transcript instead.
//!
//! A view may say `new_signed: "strip"` (W6.1): a signed part its edits invalidate, in an
//! entry newer than the view's `built_through` message, is then left out of the request
//! instead of the view being refused. Mid tool loop a reply lands between the provider
//! building a view and the runner applying it, and that reply's signed reasoning was
//! signed against the history before the view's edits. The view library's view-aware
//! planning (`plan_view`) decides which parts go; the stored view never changes.
//!
//! A session moved here from another host takes only views that cut through its move's
//! own cut or later (rule MV7): one with no cut, or an earlier cut, is refused when it is
//! handed over, when a ride brings it and at each step boundary, and the view in force
//! stays ([`CUT_BEFORE_MOVE_REFUSAL`]).
//!
//! A session whose closed messages stayed in sealed files when it moved here
//! ([`Views::border`]) is no such session: its messages from the border on are in use here
//! as they were, under numbers its provider knows. Its views may cut at the border's own
//! message, which leaves out nothing of the session's own history, or at any later one.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use crate::neutral::reply_text::PLAN_VERSION;
use cortexkit_compaction_view::render::{check_carried, plan_view, plan_view_at};
use cortexkit_compaction_view::rules::Floor;
use cortexkit_role_compaction::read::{Cursor, Entry};
use cortexkit_role_compaction::rules::{ProviderRules, SignedParts};
use cortexkit_role_compaction::view::{AppliedView, Edit, EditOp, InsertAt, View, ViewRefusal};
use cortexkit_role_compaction::SealedThrough;
use serde::{Deserialize, Serialize};
use thalamus_harness_archive::SealedThrough as Border;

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
    /// The session's latest model requests, as builds before the
    /// `runner_compaction_progress` table kept them here. Loading moves them to
    /// [`super::store::Stored::requests`], and views are never written with them again,
    /// so a step that only records a request doesn't rewrite the views.
    #[serde(default, rename = "requests", skip_serializing)]
    pub legacy_requests: Vec<Rendered>,
    /// The view each assistant message was produced under, by message id, as builds
    /// before the `runner_reply_view` table kept it here; read once and moved there
    /// (`Compaction::generated_under`), so new state leaves it empty. Some providers sign
    /// a reply's reasoning, and the signature holds only while the history before it is
    /// sent exactly as it was for that request. So the view library
    /// (`cortexkit-compaction-view`) checks a new view's edits against the history as
    /// rendered under this view.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub generated_under: BTreeMap<String, AppliedView>,
    /// Set when the session moved here from another host with its provider's first
    /// view installed before its first step ([`Views::install_moved`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moved: Option<Moved>,
    /// The number before the first part of a chat imported from outside Thalamus.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub import_tag_floor: Option<u64>,
    /// Proof for the first view of a personal fork only. Applying a view makes the two
    /// chats independent even if a later undo drops that view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub personal_fork: Option<cortexkit_role_compaction::setup::ForkedFrom>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub personal_fork_consumed: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub personal_copied_marker: bool,
    /// Set when a harness switch left the chat's closed messages in sealed files: the last
    /// of them. This session's own index starts at the number after it, and its first part
    /// takes the number after its `tag`, which [`Self::import_tag_floor`] repeats so that a
    /// build without this field still numbers the parts the same way.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub border: Option<Border>,
    /// The original cut and tail numbering on an imported cross-harness head, independent
    /// of the first view and of the source's local move record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub translated_seed: Option<TranslatedSeed>,
    /// The minimum accepted move-in reply number. Older translations did not
    /// record it separately and still use the reply to number the window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub move_in_tag_floor: Option<u64>,
    /// The provider's first view, carried by a staged harness import until its first step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_moved_view: Option<crate::moved_view::Waiting>,
    /// Where the session's window starts: the applied view's cut, once a step has
    /// seen the entry it ends at. `None` reads the whole transcript.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<WindowBase>,
    /// The message reads of the session start after while it has no window
    /// ([`Self::base`]): set when the applied view went with its window, to that window's
    /// cut when it is still on the session's path, or, when an undo removed the cut, to
    /// the message before the newest one the runner's index holds from before the change,
    /// so the window holds that newest message. A notice and the
    /// provider's reads then page from here through the index instead of from the
    /// session's start. Cleared once a view's cut gives the session a window again. A
    /// build that doesn't know the field ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<String>,
    /// The view library's plan version (`PLAN_VERSION`) the applied view was first
    /// rendered under. The view keeps rendering under that version's rules until the
    /// next view applies, so a newer library never changes the bytes of requests a view
    /// already went out in, which would rewrite the model provider's prompt cache.
    /// Builds that didn't record it rendered under [`UNRECORDED_PLAN_VERSION`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_version: Option<u32>,
    /// Binding rule the applied view first rendered under. Older views used the
    /// library's model-family fallback and keep using it when this is absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signed_parts: Option<SignedParts>,
    /// The host lowering rules ([`RENDER_EPOCH`]) the applied view was first served
    /// under. A host renders the view's requests by those rules until the next view
    /// applies, so a change in how the host lowers a request reaches only views applied
    /// after it, never the bytes of requests a view already went out in. Builds that
    /// didn't record it served under [`UNRECORDED_RENDER_EPOCH`]; an older build reading
    /// state that holds it ignores the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub render_epoch: Option<u32>,
    /// The module that handed over the applied view, as `session.applied_view` reports it
    /// (`applied_by`, W5.6): a provider treats a view another module applied as foreign and
    /// replaces it whole. Recorded when the view was accepted, from the module the daemon
    /// attested for the call that carried it, never from the call's content. `None` for a
    /// view applied before builds recorded it, and for a moved session's first view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub applied_by: Option<String>,
    /// The module that handed over the pending view, moved to `applied_by` when it applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_by: Option<String>,
    /// How requests render the applied view after a host reported it couldn't render it
    /// (compaction contract W6.6a): every `replace` of one part left out, or no view at
    /// all. The runner's own record beside the view: the view, its version and checksum
    /// stay as the provider handed them over, and `session.applied_view` names it
    /// unchanged. It holds only for the version it names ([`Self::fallback`]), so a newer
    /// applied view renders whole. A build that doesn't know the member ignores it and
    /// renders the view whole, as before.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub render_fallback: Option<RenderFallback>,
    /// Set while the host's requests start with a compaction of its own
    /// ([`HostCompacted`]). A view applies only when its cut reaches behind that (compaction
    /// contract M3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_compacted: Option<HostCompacted>,
    /// Set while the person leaves compaction to the host (compaction contract S8): the
    /// host sends its own requests, and the provider at most puts messages in front of them.
    /// `true` when it does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_to_host: Option<bool>,
}

/// A compaction that the host made by itself, without this runner.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HostCompacted {
    /// The id of the host's message or entry that holds its summary.
    pub marker: String,
    /// The newest message that the summary replaces.
    pub through: Cursor,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TranslatedSeed {
    pub cut: String,
    pub tail_mid: String,
    pub tail_ordinal: u64,
    pub numbers: Option<(u64, u64)>,
    pub tag_floor: u64,
}

impl TranslatedSeed {
    pub(crate) fn checkpoint_after_tail(&self) -> u64 {
        self.tag_floor.max(self.numbers.map_or(0, |(_, high)| high))
    }
}

/// How a view version renders after its host reported it couldn't render it
/// ([`Views::render_fallback`]). It only moves forward: from none to [`Self::Skip`] or
/// [`Self::NoView`], and from [`Self::Skip`] to [`Self::NoView`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "served", rename_all = "snake_case")]
pub enum RenderFallback {
    /// View `version` renders without any `replace` of part `part` of message `mid`.
    Skip {
        version: u64,
        mid: String,
        part: String,
    },
    /// View `version` doesn't render: requests render as with no view applied.
    NoView { version: u64 },
}

impl RenderFallback {
    /// The view version the record is about.
    pub fn version(&self) -> u64 {
        match self {
            Self::Skip { version, .. } | Self::NoView { version } => *version,
        }
    }
}

/// Where a host reports it couldn't render an accepted view: one `replace` (`mid`, `part`
/// and the edit's own `field`), a message (`mid` alone), or nowhere it can name (all
/// absent). Compaction contract W6.5 `render_failed`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FailedAt {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub part: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
}

impl FailedAt {
    /// One of the three shapes the contract allows: a `part` without a `mid` is dropped,
    /// and a `field` without a `part`, so a partial location names only what it can.
    pub fn normalized(mut self) -> Self {
        if self.mid.is_none() {
            self.part = None;
        }
        if self.part.is_none() {
            self.field = None;
        }
        self
    }
}

/// What [`Views::render_failed`] decided: the record it moved to and the `render_failed`
/// refusal the provider is owed for it.
#[derive(Clone, Debug, PartialEq)]
pub struct FallbackMove {
    pub fallback: RenderFallback,
    pub report: ViewRefusal,
}

/// The plan version a view applied by a build that didn't record one renders under:
/// those builds rendered every view with the view library's version 2, where the sends
/// riding a tool result follow it even when the view replaced its output.
pub const UNRECORDED_PLAN_VERSION: u32 = 2;

/// The host render epoch of a view applied now.
pub const RENDER_EPOCH: u32 = 7;

/// The epoch from which a view's output and attachment edits of one tool result apply
/// together to the stored result, on all three hosts.
///
/// The epoch before it, 2, is OpenCode 2's alone: its own failed tool result
/// (`{type: "error", value}`) keeps that shape when a view replaces its output, takes
/// its part number in front of its text, and is followed by the sends that rode it
/// (`opencode2-plugin/thalamus/render.ts`).
pub const RENDER_EPOCH_RESULT_EDITS: u32 = 3;

/// The epoch from which OpenCode 2 rebuilds a failed or cut-off reply kept below its
/// compaction marker the way OpenCode 2.3.0 converts one: only up to its last local call
/// that ran, without calls that never ran or reasoning no output followed. Before it,
/// such a reply keeps OpenCode 2.2.3's form (`opencode2-plugin/thalamus/restore.ts`).
/// Pi and the Claude Code gateway render it as their newest rules.
pub const RENDER_EPOCH_CUT_REPLIES: u32 = 4;

/// The epoch from which OpenCode 2 sends its effort marker (the system message OpenCode
/// writes for an effort change) with the turn it changes when a request is rendered from
/// a plan that keeps that turn. Before it, such a request leaves the marker out, and the
/// model runs that turn at the session's earlier effort
/// (`opencode2-plugin/thalamus/render.ts`). Pi and the Claude Code gateway don't read this
/// epoch.
pub const RENDER_EPOCH_EFFORT_MARKERS: u32 = 5;

/// The epoch from which OpenCode 2 leaves its own notes out of every request: the system
/// messages OpenCode writes itself, such as a new day's date or OpenCode 2.4.5's note
/// that its Code Mode tool catalog changed. The session's plan gives its system text and
/// tools, so these notes describe a harness the model doesn't run. Before it, they go out
/// as OpenCode built them (`opencode2-plugin/thalamus/render.ts`). Their rows stay
/// entries of the session's compaction history, so no session's entry numbers change. Pi
/// and the Claude Code gateway don't read this epoch.
pub const RENDER_EPOCH_HOST_NOTES: u32 = 6;

/// The epoch from which a reply whose own leading number is the one it renders under goes
/// out byte for byte as the model wrote it when cleaning would change only white space
/// ([`numbered_reply`]). Before it, such a reply's white space after the number and at its
/// end is normalised, on every host.
pub const RENDER_EPOCH_OWN_BYTES: u32 = 7;

/// The epoch from which a reply keeps its own section signs
/// ([`super::reply_text::KEEPS_SECTION_SIGNS`]). No view gets it yet: a chat that the module's
/// next version served under it goes on under it after an undo, so its requests keep their bytes.
pub const RENDER_EPOCH_SECTION_SIGNS: u32 = 8;

/// A reply's text as a request shows it: the number `tag`, then `written` cleaned of the
/// numbers the model echoed into it. From [`RENDER_EPOCH_OWN_BYTES`] on, a text the model
/// already started with that number stays exactly as written unless cleaning removes more
/// than white space (rule T7 of the compaction contract). The provider holds those bytes
/// from when the model wrote them, so any other form ends the cached prefix there. The
/// OpenCode 2 plugin and the Pi extension carry the same rule as `numberedReply`.
pub fn numbered_reply(tag: u64, written: &str, epoch: u32) -> String {
    use super::reply_text::{clean_for, KEEPS_SECTION_SIGNS};
    use cortexkit_compaction_view::clean::is_js_space;
    let number = cortexkit_compaction_view::tags::tag_prefix(tag);
    let rule = match epoch {
        RENDER_EPOCH_SECTION_SIGNS.. => KEEPS_SECTION_SIGNS,
        _ => PLAN_VERSION,
    };
    let cleaned = clean_for(rule, written);
    let own = written.strip_prefix(number.trim_end());
    if epoch >= RENDER_EPOCH_OWN_BYTES
        && own.is_some_and(|rest| rest.trim_matches(is_js_space) == cleaned)
    {
        return written.to_owned();
    }
    number + &cleaned
}

/// The host lowering rules of a view applied by a build that didn't record them, and of
/// a session with no applied view: the rules every request was served under before
/// epochs were recorded.
pub const UNRECORDED_RENDER_EPOCH: u32 = 1;

/// The cut a session's window starts after. A step reads only the entries after
/// `through`, numbered from `ordinal` + 1, their parts above `checkpoint`. Entries up
/// to the cut never render, and never change unless a revert removes the cut's entry,
/// which the next read finds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowBase {
    /// The last entry the cut leaves out.
    pub through: String,
    /// That entry's ordinal.
    pub ordinal: u64,
    /// The highest part number given up to and including that entry.
    pub checkpoint: u64,
}

/// Why a view doesn't fit the entries it was checked against.
#[derive(Clone, Debug, PartialEq)]
pub enum Fit {
    /// The view doesn't apply, as the view library refuses it.
    Refused(ViewRefusal),
    /// The entries are a window, and the view names a message before it: check it
    /// over the whole transcript.
    Outside(String),
}

impl From<ViewRefusal> for Fit {
    fn from(refusal: ViewRefusal) -> Self {
        Self::Refused(refusal)
    }
}

/// How a moved session's parts are numbered. Parts after the cut at `through` start
/// above `checkpoint`. A harness translation sets that checkpoint to preserve the
/// kept message's numbers; other moves get it from the provider. Parts behind the cut
/// keep their positional numbers, which no request shows.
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
    /// The provider's first view cannot lower the move's recorded part-number floor.
    CheckpointBeforeMove { checkpoint: u64, floor: u64 },
    /// The view doesn't apply to the session's transcript, as `session.apply_view`
    /// would refuse it.
    Refused(ViewRefusal),
    /// The view names message `0`, before the window it was checked over: it is
    /// checked again over the whole transcript.
    Outside(String),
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
    /// The runner's estimate of the request's size, in tokens, which a later step's
    /// estimate is measured against once the provider reports this request's real size.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub estimate: Option<u64>,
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
    pub fn seeded_move(moved: Moved) -> Self {
        Self {
            moved: Some(moved),
            ..Self::default()
        }
    }

    /// The number of the first message the session's own history holds: 1, or the one
    /// after its border.
    pub fn first_ordinal(&self) -> u64 {
        self.border.as_ref().map_or(1, |border| border.ordinal + 1)
    }

    /// Where the session's own history starts, as a window: after its border's message. A view
    /// that cuts there leaves out only messages this session doesn't hold.
    pub fn border_window(&self) -> Option<WindowBase> {
        self.border.as_ref().map(|border| WindowBase {
            through: border.mid.clone(),
            ordinal: border.ordinal,
            checkpoint: border.tag_checkpoint,
        })
    }

    /// [`Self::border_window`] when `through` is the border's message.
    pub fn window_at_border(&self, through: &str) -> Option<WindowBase> {
        self.border_window().filter(|base| base.through == through)
    }

    /// The last message that this chat serves from sealed files, as Setup and notices name it.
    /// Its parts, and those of every message before it, are named by their positions.
    pub fn sealed_through(&self) -> Option<SealedThrough> {
        let border = self.border.as_ref()?;
        Some(SealedThrough::new(
            border.ordinal,
            &border.mid,
            border.tag_checkpoint,
        ))
    }

    /// The applied view's name, as notices and Setup report it.
    pub fn applied_name(&self) -> Option<AppliedView> {
        self.applied.as_ref().map(View::applied)
    }

    /// The plan version the applied view renders under: the one it was first rendered
    /// under. Without an applied view, the library's own.
    pub fn applied_plan_version(&self) -> u32 {
        match self.applied {
            Some(_) => self.plan_version.unwrap_or(UNRECORDED_PLAN_VERSION),
            None => PLAN_VERSION,
        }
    }

    pub fn rendering_rules(&self, model: &str, current: &ProviderRules) -> ProviderRules {
        if self.applied.is_none() {
            return current.clone();
        }
        let mut rules = super::setup::rules(model, None);
        if let Some(signed_parts) = &self.signed_parts {
            rules.signed_parts = signed_parts.clone();
        }
        rules
    }

    /// The host lowering rules the applied view is served under: the ones it was first
    /// served under. A session with no applied view keeps the rules its requests have gone
    /// out under so far, [`UNRECORDED_RENDER_EPOCH`], until its next view applies.
    pub fn applied_render_epoch(&self) -> u32 {
        match self.applied {
            Some(_) => self.render_epoch.unwrap_or(UNRECORDED_RENDER_EPOCH),
            None => UNRECORDED_RENDER_EPOCH,
        }
    }

    /// The applied view's rendering fallback, when it has one: a record naming another
    /// version (written before that version stopped being applied, by a build that
    /// didn't clear it) holds nothing.
    pub fn fallback(&self) -> Option<&RenderFallback> {
        let applied = self.applied.as_ref()?;
        self.render_fallback
            .as_ref()
            .filter(|fallback| fallback.version() == applied.version)
    }

    /// The applied view as requests render it, for where its cut takes the window, the
    /// host's marker and the reads: none while its fallback renders no view.
    pub fn rendered(&self) -> Option<&View> {
        match self.fallback() {
            Some(RenderFallback::NoView { .. }) => None,
            _ => self.applied.as_ref(),
        }
    }

    /// The view every render plan of the applied view is built from
    /// ([`super::plan::host_plan`]): the applied view, without every `replace` of the part
    /// its fallback skips, or none while its fallback renders no view.
    pub fn served(&self) -> Option<Cow<'_, View>> {
        let applied = self.rendered()?;
        match self.fallback() {
            Some(RenderFallback::Skip { mid, part, .. }) => {
                Some(Cow::Owned(without_replaces(applied, mid, part)))
            }
            _ => Some(Cow::Borrowed(applied)),
        }
    }

    /// A host couldn't render applied view `version` where `at` says (compaction contract
    /// W6.6a). Move its fallback one way: from none to skipping every `replace` of the
    /// named part, when the applied view has one and the view without them still applies
    /// to `entries` (read as `window` says) under `rules` and `floor`, else to no view; and
    /// from a skip to no view. A version already rendering no view, or one no longer
    /// applied, changes nothing. Returns the move and the report the provider is owed for
    /// it: the skipped part (`mid`, `part`, and `field` as the host gave it), or, for no
    /// view, the message alone or no location, never a part.
    ///
    /// Moving to no view also drops the window the view's cut gave the session, as a
    /// dropped view does: the next step reads its whole history.
    pub fn render_failed(
        &mut self,
        version: u64,
        at: &FailedAt,
        entries: &[Entry],
        window: Option<&WindowBase>,
        rules: &ProviderRules,
        floor: Floor<'_>,
    ) -> Option<FallbackMove> {
        let applied = self
            .applied
            .as_ref()
            .filter(|view| view.version == version)?;
        let fallback = match (self.fallback(), &at.mid, &at.part) {
            (Some(RenderFallback::NoView { .. }), _, _) => return None,
            (None, Some(mid), Some(part)) if replaces(applied, mid, part) => {
                let candidate = without_replaces(applied, mid, part);
                match fits_at(
                    self.applied_plan_version(),
                    &candidate,
                    entries,
                    window,
                    rules,
                    floor,
                ) {
                    Ok(()) => RenderFallback::Skip {
                        version,
                        mid: mid.clone(),
                        part: part.clone(),
                    },
                    Err(_) => RenderFallback::NoView { version },
                }
            }
            _ => RenderFallback::NoView { version },
        };
        let report = match (&fallback, &at.mid) {
            (RenderFallback::Skip { mid, part, .. }, _) => {
                ViewRefusal::render_failed_edit(mid.clone(), part.clone(), at.field.clone())
            }
            (RenderFallback::NoView { .. }, Some(mid)) => {
                ViewRefusal::render_failed_message(mid.clone())
            }
            (RenderFallback::NoView { .. }, None) => ViewRefusal::render_failed(),
        };
        self.render_fallback = Some(fallback.clone());
        if matches!(fallback, RenderFallback::NoView { .. }) {
            // As `rebase` would find with no rendered cut: reads start after the cut the
            // window had, and requests render the whole history.
            self.anchor = self.anchored(None);
            self.base = None;
        }
        Some(FallbackMove { fallback, report })
    }

    /// Check a view the provider handed over (`session.apply_view`) against the
    /// session's `entries` and `rules`, and keep it for the next step boundary. A refused
    /// view changes nothing. `window` says how `entries` were read ([`window_edits`]).
    /// The view's module isn't recorded: [`Self::accept_from`] records it.
    pub fn accept(
        &mut self,
        view: View,
        entries: &[Entry],
        window: Option<&WindowBase>,
        rules: &ProviderRules,
        floor: Floor<'_>,
    ) -> Result<(), Fit> {
        self.accept_from(None, view, entries, window, rules, floor)
    }

    /// [`Self::accept`], recording `by`, the module that handed the view over
    /// ([`Self::applied_by`]).
    pub fn accept_from(
        &mut self,
        by: Option<&str>,
        view: View,
        entries: &[Entry],
        window: Option<&WindowBase>,
        rules: &ProviderRules,
        floor: Floor<'_>,
    ) -> Result<(), Fit> {
        self.admissible(&view)?;
        self.fits_here(&view, entries, window, rules, floor)?;
        self.pending = Some(view);
        self.pending_by = by.map(str::to_owned);
        Ok(())
    }

    /// Validate before taking a private copy: a refused view changes no stored views.
    pub fn accept_shared(
        current: &mut Arc<Self>,
        by: Option<&str>,
        view: View,
        entries: &[Entry],
        window: Option<&WindowBase>,
        rules: &ProviderRules,
        floor: Floor<'_>,
    ) -> Result<(), Fit> {
        current.admissible(&view)?;
        current.fits_here(&view, entries, window, rules, floor)?;
        let current = Arc::make_mut(current);
        current.pending = Some(view);
        current.pending_by = by.map(str::to_owned);
        Ok(())
    }

    pub fn accept_unchecked_shared(
        current: &mut Arc<Self>,
        by: Option<&str>,
        view: View,
    ) -> Result<(), ViewRefusal> {
        current.admissible(&view)?;
        let current = Arc::make_mut(current);
        current.pending = Some(view);
        current.pending_by = by.map(str::to_owned);
        Ok(())
    }

    /// Keep `view`, handed over by module `by`, for the next step boundary after only the
    /// checks that don't read the transcript (checksum, version, a moved session's cut,
    /// carried edits): it is checked over the whole transcript at that boundary, as every
    /// pending view is checked again there.
    pub fn accept_unchecked_from(
        &mut self,
        by: Option<&str>,
        view: View,
    ) -> Result<(), ViewRefusal> {
        self.admissible(&view)?;
        self.pending = Some(view);
        self.pending_by = by.map(str::to_owned);
        Ok(())
    }

    /// Stop rendering with the applied view, which no longer fits the transcript, and
    /// return it.
    pub fn take_applied(&mut self) -> Option<View> {
        self.applied_by = None;
        self.signed_parts = None;
        self.render_fallback = None;
        self.applied.take()
    }

    fn admissible(&self, view: &View) -> Result<(), ViewRefusal> {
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
        // A moved session's view always cuts (MV7); where its cut lies needs the
        // transcript ([`Self::reaches_the_move`]).
        if cut_through(view).is_none() {
            if let Some(moved) = &self.moved {
                return Err(CUT_BEFORE_MOVE_REFUSAL(moved));
            }
            if let Some(border) = &self.border {
                return Err(cut_before_border(border));
            }
        }
        check_carried(self.applied.as_ref(), view)
    }

    /// Whether `view` applies to `entries`, read as `window` says, on this session.
    fn fits_here(
        &self,
        view: &View,
        entries: &[Entry],
        window: Option<&WindowBase>,
        rules: &ProviderRules,
        floor: Floor<'_>,
    ) -> Result<(), Fit> {
        match self.left_to_host {
            Some(head) => only_puts_in_front(view, head).map_err(Fit::Refused)?,
            None => self.reaches_host_compaction(view, entries, window)?,
        }
        // `entries` don't hold the border's message, so a cut there is read as the window
        // it is: every message of the session's own.
        let border = cut_through(view)
            .filter(|_| window.is_none())
            .and_then(|through| self.window_at_border(through));
        let fit = fits(view, entries, window.or(border.as_ref()), rules, floor)
            .and_then(|()| self.reaches_the_move(view, entries, window));
        match fit {
            Err(Fit::Outside(mid)) if border.is_some() => {
                Err(Fit::Refused(ViewRefusal::UnknownMessage { mid }))
            }
            fit => fit,
        }
    }

    /// Whether `view` reaches behind the host's own compaction. A cut that `entries` don't
    /// hold is left to the check of the window itself.
    fn reaches_host_compaction(
        &self,
        view: &View,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<(), Fit> {
        let Some(compacted) = &self.host_compacted else {
            return Ok(());
        };
        let cut = cut_through(view).map(|through| ordinal_of(entries, window, through));
        match cut {
            Some(Some(cut)) if cut >= compacted.through.ordinal => Ok(()),
            Some(None) => Ok(()),
            _ => Err(Fit::Refused(cut_before_host_compaction(compacted))),
        }
    }

    /// The newest message that the host's own compaction replaces, while no view applies
    /// because of it: what Setup and notices name.
    pub fn waits_behind(&self) -> Option<&Cursor> {
        self.host_compacted
            .as_ref()
            .filter(|_| self.left_to_host.is_none() && self.rendered().is_none())
            .map(|compacted| &compacted.through)
    }

    /// The host's requests start with its own compaction from now on, or don't any more.
    /// `reached` holds the cuts, among those of the views here, that lie behind it. The views
    /// that don't are dropped, and their refusals returned for the next notice.
    pub fn note_host_compaction(
        &mut self,
        now: Option<HostCompacted>,
        reached: &[String],
    ) -> Vec<(u64, ViewRefusal)> {
        let before = std::mem::replace(&mut self.host_compacted, now);
        let Some(compacted) = self.host_compacted.clone() else {
            if before.is_some_and(|before| self.anchor == Some(before.through.mid)) {
                self.anchor = None;
            }
            return Vec::new();
        };
        let mut refused = Vec::new();
        if self.left_to_host.is_none() {
            let short = |view: &View| cut_through(view).is_none_or(|cut| !reached.contains(cut));
            if self.applied.as_ref().is_some_and(short) {
                let version = self.take_applied().expect("checked above").version;
                refused.push((version, cut_before_host_compaction(&compacted)));
            }
            if self.pending.as_ref().is_some_and(short) {
                let version = self.pending.take().expect("checked above").version;
                self.pending_by = None;
                refused.push((version, cut_before_host_compaction(&compacted)));
            }
        }
        if self.rendered().and_then(cut_through).is_none() {
            self.base = None;
            self.anchor = Some(compacted.through.mid);
        }
        refused
    }

    /// The provider answered Setup with who compacts the session from now on. Views made for
    /// the other way are dropped. The refusal of one that the provider can't know about is
    /// returned for the next notice.
    pub fn leave_to_host(&mut self, left: Option<bool>) -> Option<(u64, ViewRefusal)> {
        if self.left_to_host == left {
            return None;
        }
        self.left_to_host = left;
        self.pending = None;
        self.pending_by = None;
        let through = self
            .host_compacted
            .as_ref()
            .map(|compacted| compacted.through.mid.clone())
            .or_else(|| {
                let written = self.marker.as_ref().filter(|marker| marker.written);
                written.map(|marker| marker.through.clone())
            });
        // A view that only puts messages in front goes on where the host never compacted.
        if left.is_none() && through.is_none() {
            return None;
        }
        let applied = self.take_applied()?;
        self.anchor = self.anchored(None);
        self.base = None;
        through.filter(|_| left.is_none()).map(|compacted_through| {
            let refusal = ViewRefusal::CutBeforeHostCompaction { compacted_through };
            (applied.version, refusal)
        })
    }

    /// The messages that the provider puts in front of the host's own requests. A view that
    /// waits applies now: there is no cut to check, and [`Self::accept`] checked its edits.
    pub fn in_front(&mut self) -> Option<&View> {
        if self.left_to_host != Some(true) {
            return None;
        }
        if let Some(pending) = self.pending.take() {
            self.applied = Some(pending);
            self.consume_personal_fork();
            self.applied_by = self.pending_by.take();
            self.plan_version = Some(PLAN_VERSION);
            self.render_epoch = Some(RENDER_EPOCH);
            self.signed_parts = None;
            self.render_fallback = None;
        }
        self.applied.as_ref()
    }

    /// Whether `view` keeps rule MV7 on a session moved here from another host: its cut
    /// goes through the move's own cut entry ([`Moved::through`]) or a later entry of
    /// `entries`, read as `window` says. The moved history is numbered by position and the
    /// parts after the move's cut from above the provider's checkpoint, so a view cutting
    /// earlier would show the model the moved history under numbers the provider never
    /// gave it, and a window or a host marker at such a cut would number the parts after
    /// the move's cut a second way. A cut whose entry isn't in a window is checked over the
    /// whole transcript ([`Fit::Outside`]). A session that didn't move keeps every view.
    fn reaches_the_move(
        &self,
        view: &View,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<(), Fit> {
        let Some(moved) = &self.moved else {
            return Ok(());
        };
        let refused = || Fit::Refused(CUT_BEFORE_MOVE_REFUSAL(moved));
        let Some(through) = cut_through(view) else {
            return Err(refused());
        };
        if ordinal_of(entries, window, through).is_none() && window.is_some() {
            return Err(Fit::Outside(through.clone()));
        }
        if cut_before_move(entries, window, through, moved) {
            return Err(refused());
        }
        Ok(())
    }

    /// Whether the applied or pending view needs entries outside the kept window.
    pub fn reaches_outside(&self, entries: &[Entry], window: Option<&WindowBase>) -> bool {
        [self.rendered(), self.pending.as_ref()]
            .into_iter()
            .flatten()
            .any(|view| window_edits(view, entries, window).is_err())
    }

    /// Move the window's start to the applied view's cut, once `entries` (read as
    /// `window` says) hold the entry it ends at. A view without a cut, or a cut no
    /// longer in `entries` (a revert removed it, or it lies before the window), reads
    /// the whole transcript next time, which finds it if it is there.
    pub fn rebase(&mut self, entries: &[Entry], window: Option<&WindowBase>) {
        let base = self.rebased(entries, window);
        self.anchor = self.anchored(base.as_ref());
        self.base = base;
    }

    /// Keep the shared views when rebasing would leave the window unchanged.
    pub fn rebase_shared(current: &mut Arc<Self>, entries: &[Entry], window: Option<&WindowBase>) {
        let base = current.rebased(entries, window);
        let anchor = current.anchored(base.as_ref());
        if base != current.base || anchor != current.anchor {
            let current = Arc::make_mut(current);
            current.base = base;
            current.anchor = anchor;
        }
    }

    /// [`Self::anchor`] once the window becomes `base`: none while the session has a
    /// window. When the window goes with the applied view (a plan the view no longer
    /// fits), its cut, which a read just found on the session's path, keeps starting reads.
    fn anchored(&self, base: Option<&WindowBase>) -> Option<String> {
        if base.is_some() {
            return None;
        }
        match (&self.anchor, &self.base) {
            (Some(anchor), _) => Some(anchor.clone()),
            (None, Some(old)) if self.rendered().is_none() => Some(old.through.clone()),
            (None, _) => None,
        }
    }

    fn rebased(&self, entries: &[Entry], window: Option<&WindowBase>) -> Option<WindowBase> {
        let through = self.rendered().and_then(cut_through).cloned()?;
        if self
            .base
            .as_ref()
            .is_some_and(|base| base.through == through)
        {
            return self.base.clone();
        }
        if let Some(base) = self.window_at_border(&through) {
            return Some(base);
        }
        // A window read after the applied view's own cut is that cut's window.
        if let Some(window) = window.filter(|window| window.through == through) {
            return Some(window.clone());
        }
        let entry = entries.iter().find(|entry| entry.mid == through)?;
        let ordinal = entry.ordinal;
        let checkpoint = self.checkpoint_through(entries, &through, window)?;
        Some(WindowBase {
            through,
            ordinal,
            checkpoint,
        })
    }

    pub(crate) fn checkpoint_through(
        &self,
        entries: &[Entry],
        through: &str,
        window: Option<&WindowBase>,
    ) -> Option<u64> {
        checkpoint_through(entries, through, window, self.moved.as_ref()).map(|checkpoint| {
            checkpoint
                .max(self.import_tag_floor.unwrap_or(0))
                .max(self.resumes_above(through).unwrap_or(0))
        })
    }

    /// Whether the session's messages came here in use and with their own numbers: after a
    /// border, or all of them when nothing of the chat was closed. Any other move brought its
    /// history behind a cut ([`Self::moved`]).
    pub fn moved_in_use(&self) -> bool {
        self.translated_seed.is_some() && (self.border.is_some() || self.moved.is_none())
    }

    /// The number the parts after message `through` start above, when it is the newest
    /// message a move brought here in use. The chat may have given higher numbers
    /// than its messages still carry, to one an undo removed or to texts that became one
    /// part here, and no new part may take one of them again.
    pub fn resumes_above(&self, through: &str) -> Option<u64> {
        self.translated_seed
            .as_ref()
            .filter(|seed| self.moved_in_use() && seed.tail_mid == through)
            .map(TranslatedSeed::checkpoint_after_tail)
    }

    /// Install a chat's first view, which waits for the chat's first step. The provider can hand
    /// over a later view before that step. It stays pending meanwhile, and the next step boundary
    /// checks it over the first view, like every pending view.
    fn install_first(
        &mut self,
        install: impl FnOnce(&mut Self) -> Result<(), InstallRefusal>,
    ) -> Result<(), InstallRefusal> {
        if self.applied.is_some() || (self.moved.is_some() && self.base.is_some()) {
            return Err(InstallRefusal::HasView);
        }
        let later = (self.pending.take(), self.pending_by.take());
        let installed = install(self);
        (self.pending, self.pending_by) = later;
        installed
    }

    /// Apply an imported chat's first view before intake. A cut uses the same checks
    /// and window as a move; without a cut the whole transcript stays in the window.
    pub fn install_imported(
        &mut self,
        view: View,
        tag_floor: u64,
        entries: &[Entry],
        window: Option<&WindowBase>,
        rules: &ProviderRules,
        floor: Floor<'_>,
    ) -> Result<(), InstallRefusal> {
        self.install_first(|views| {
            views.install_imported_now(view, tag_floor, entries, window, rules, floor)
        })
    }

    fn install_imported_now(
        &mut self,
        view: View,
        tag_floor: u64,
        entries: &[Entry],
        window: Option<&WindowBase>,
        rules: &ProviderRules,
        floor: Floor<'_>,
    ) -> Result<(), InstallRefusal> {
        if let Some(through) = cut_through(&view) {
            let checkpoint = checkpoint_through(entries, through, window, None)
                .unwrap_or(tag_floor)
                .max(tag_floor);
            self.install_moved(view, checkpoint, entries, window, rules, floor)?;
        } else {
            let mut checked = self.clone();
            checked
                .accept(view, entries, None, rules, floor)
                .map_err(|fit| match fit {
                    Fit::Refused(refusal) => InstallRefusal::Refused(refusal),
                    Fit::Outside(mid) => {
                        InstallRefusal::Refused(ViewRefusal::UnknownMessage { mid })
                    }
                })?;
            if let Some((_, refusal)) = checked.at_step_boundary(entries, None, rules, floor) {
                return Err(InstallRefusal::Refused(refusal));
            }
            checked.base = None;
            checked.anchor = None;
            checked.waiting_moved_view = None;
            *self = checked;
        }
        self.import_tag_floor = Some(tag_floor);
        Ok(())
    }

    /// Install `view`, the first view of a session whose messages came here in use
    /// ([`Self::moved_in_use`]), before its first step. Only after a border it has to cut. `entries` are all its own messages.
    /// They keep the numbers they have, so unlike [`Self::install_moved`] this starts no
    /// numbering of its own, and later views may cut at any of them.
    pub fn install_after_border(
        &mut self,
        view: View,
        entries: &[Entry],
        rules: &ProviderRules,
        floor: Floor<'_>,
    ) -> Result<(), InstallRefusal> {
        self.install_first(|views| views.install_after_border_now(view, entries, rules, floor))
    }

    fn install_after_border_now(
        &mut self,
        view: View,
        entries: &[Entry],
        rules: &ProviderRules,
        floor: Floor<'_>,
    ) -> Result<(), InstallRefusal> {
        let mut checked = self.clone();
        checked
            .accept(view, entries, None, rules, floor)
            .map_err(|fit| match fit {
                Fit::Refused(refusal) => InstallRefusal::Refused(refusal),
                Fit::Outside(mid) => InstallRefusal::Refused(ViewRefusal::UnknownMessage { mid }),
            })?;
        if let Some((_, refusal)) = checked.at_step_boundary(entries, None, rules, floor) {
            return Err(InstallRefusal::Refused(refusal));
        }
        checked.rebase(entries, None);
        checked.waiting_moved_view = None;
        *self = checked;
        Ok(())
    }

    /// Install `view`, the first view of a session moved here from another host, before
    /// its first step: checked as `session.apply_view` checks a view (against no earlier
    /// view, since it is the session's first), then applied at once, with the numbering
    /// `checkpoint` at its cut. `entries` are read as `window` says: the window
    /// after the view's own cut, or the whole transcript when `window` is `None`.
    pub fn install_moved(
        &mut self,
        view: View,
        checkpoint: u64,
        entries: &[Entry],
        window: Option<&WindowBase>,
        rules: &ProviderRules,
        floor: Floor<'_>,
    ) -> Result<(), InstallRefusal> {
        self.install_first(|views| {
            views.install_moved_now(view, checkpoint, entries, window, rules, floor)
        })
    }

    fn install_moved_now(
        &mut self,
        view: View,
        checkpoint: u64,
        entries: &[Entry],
        window: Option<&WindowBase>,
        rules: &ProviderRules,
        floor: Floor<'_>,
    ) -> Result<(), InstallRefusal> {
        if let Some(moved) = self
            .moved
            .as_ref()
            .filter(|moved| checkpoint < moved.checkpoint)
        {
            return Err(InstallRefusal::CheckpointBeforeMove {
                checkpoint,
                floor: moved.checkpoint,
            });
        }
        let through = cut_through(&view).ok_or(InstallRefusal::NoCut)?.clone();
        let ordinal = match window {
            Some(window) if window.through == through => Some(window.ordinal),
            _ => entries
                .iter()
                .find(|entry| entry.mid == through)
                .map(|entry| entry.ordinal),
        };
        let checked = self.clone();
        self.accept(view, entries, window, rules, floor)
            .map_err(|fit| match fit {
                Fit::Refused(refusal) => InstallRefusal::Refused(refusal),
                Fit::Outside(mid) if window.is_some() => InstallRefusal::Outside(mid),
                Fit::Outside(mid) => InstallRefusal::Refused(ViewRefusal::UnknownMessage { mid }),
            })?;
        if let Some((_, refusal)) = self.at_step_boundary(entries, window, rules, floor) {
            *self = checked;
            return Err(InstallRefusal::Refused(refusal));
        }
        self.moved = Some(Moved {
            through: through.clone(),
            checkpoint,
        });
        self.waiting_moved_view = None;
        // The accepted view's cut is in `entries`, so the window starts after it, above
        // the move's checkpoint.
        if let Some(ordinal) = ordinal {
            self.anchor = None;
            self.base = Some(WindowBase {
                through,
                ordinal,
                checkpoint,
            });
        }
        Ok(())
    }

    /// At a step boundary, start rendering with the pending view if it still fits the
    /// transcript. A pending view that no longer fits is dropped, and its refusal is
    /// returned for the next notice (`view_refused`); the applied view stays. A pending
    /// view that names a message before the window `entries` are waits for a step that
    /// reads the whole transcript.
    pub fn at_step_boundary(
        &mut self,
        entries: &[Entry],
        window: Option<&WindowBase>,
        rules: &ProviderRules,
        floor: Floor<'_>,
    ) -> Option<(u64, ViewRefusal)> {
        let pending = self.pending.take()?;
        let fit = self.fits_here(&pending, entries, window, rules, floor);
        self.finish_boundary(pending, fit, rules)
    }

    /// At a step boundary, drop the pending view if it doesn't cut through
    /// `unknown_through` or later ([`cut_before_numbers`]), and return its refusal for the
    /// next notice (`view_refused`); the applied view stays.
    pub fn refuse_pending_before_numbers(
        current: &mut Arc<Self>,
        entries: &[Entry],
        window: Option<&WindowBase>,
        unknown_through: Option<&str>,
    ) -> Option<(u64, ViewRefusal)> {
        let refusal =
            cut_before_numbers(current.pending.as_ref()?, entries, window, unknown_through)?;
        let current = Arc::make_mut(current);
        let pending = current.pending.take()?;
        current.pending_by = None;
        Some((pending.version, refusal))
    }

    /// An absent pending view, or one waiting for a wider window, changes nothing.
    pub fn at_step_boundary_shared(
        current: &mut Arc<Self>,
        entries: &[Entry],
        window: Option<&WindowBase>,
        rules: &ProviderRules,
        floor: Floor<'_>,
    ) -> Option<(u64, ViewRefusal)> {
        let pending = current.pending.as_ref()?;
        let fit = current.fits_here(pending, entries, window, rules, floor);
        if matches!(fit, Err(Fit::Outside(_))) {
            return None;
        }
        let current = Arc::make_mut(current);
        let pending = current.pending.take().expect("checked pending view");
        current.finish_boundary(pending, fit, rules)
    }

    fn finish_boundary(
        &mut self,
        pending: View,
        fit: Result<(), Fit>,
        rules: &ProviderRules,
    ) -> Option<(u64, ViewRefusal)> {
        match fit {
            Ok(()) => {
                self.applied = Some(pending);
                self.consume_personal_fork();
                self.applied_by = self.pending_by.take();
                self.plan_version = Some(PLAN_VERSION);
                self.signed_parts = Some(rules.signed_parts.clone());
                self.render_epoch = Some(RENDER_EPOCH);
                // A new version starts rendering whole.
                self.render_fallback = None;
                None
            }
            Err(Fit::Outside(_)) => {
                self.pending = Some(pending);
                None
            }
            Err(Fit::Refused(refusal)) => {
                self.pending_by = None;
                Some((pending.version, refusal))
            }
        }
    }

    fn consume_personal_fork(&mut self) {
        if self.personal_fork.take().is_some() || self.personal_copied_marker {
            self.personal_fork_consumed = true;
        }
    }
}

/// `view`'s edits as the view library takes them over `entries`. Over the whole
/// transcript (`window` is `None`), all of them. Over a window, every edit but the
/// window base's own cut, which the window already starts after: the library renders
/// the window as it would the whole transcript under that cut. An edit naming another
/// message outside the window gives that message's id, and the view is checked over the
/// whole transcript instead.
pub fn window_edits<'a>(
    view: &'a View,
    entries: &[Entry],
    window: Option<&WindowBase>,
) -> Result<Cow<'a, [Edit]>, String> {
    let Some(base) = window else {
        return Ok(Cow::Borrowed(&view.edits[..]));
    };
    let present: HashSet<&str> = entries.iter().map(|entry| entry.mid.as_str()).collect();
    let mut edits = Vec::with_capacity(view.edits.len());
    for edit in &view.edits {
        let named = match &edit.op {
            EditOp::Cut { through } if *through == base.through => continue,
            EditOp::Cut { through } => Some(through),
            EditOp::Drop { mid, .. } | EditOp::Replace { mid, .. } => Some(mid),
            EditOp::Insert {
                at: InsertAt::Before(mid),
                ..
            } => Some(mid),
            _ => None,
        };
        if let Some(mid) = named.filter(|mid| !present.contains(mid.as_str())) {
            return Err(mid.clone());
        }
        edits.push(edit.clone());
    }
    Ok(Cow::Owned(edits))
}

/// The highest part number given up to and including entry `through` of `entries`,
/// read as `window` says. Over a window, numbers continue above its base's checkpoint
/// (the base's own entry gives exactly that checkpoint). Over the whole transcript of a
/// session moved here from another host, the moved history's numbers are positional and
/// never shown, so numbering resumes above the provider's checkpoint after the move's
/// cut. `None` when `entries` don't hold `through`.
pub fn checkpoint_through(
    entries: &[Entry],
    through: &str,
    window: Option<&WindowBase>,
    moved: Option<&Moved>,
) -> Option<u64> {
    if let Some(base) = window.filter(|base| base.through == through) {
        return Some(base.checkpoint);
    }
    let end = entries.iter().position(|entry| entry.mid == through)?;
    let (from, floor) = match (window, moved) {
        (Some(base), _) => (0, base.checkpoint),
        (None, Some(moved)) => match entries.iter().position(|entry| entry.mid == moved.through) {
            Some(at) if at <= end => (at + 1, moved.checkpoint),
            // A cut before the move's: numbers there are the positional ones.
            Some(_) => (0, 0),
            // The move's cut is gone (a revert): every entry is numbered above it.
            None => (0, moved.checkpoint),
        },
        (None, None) => (0, 0),
    };
    Some(
        entries[from..=end]
            .iter()
            .flat_map(|entry| entry.parts.iter().filter_map(|part| part.tag))
            .max()
            .unwrap_or(floor)
            .max(floor),
    )
}

/// The id of the last message `view`'s cut leaves out, if it has one.
pub fn cut_through(view: &View) -> Option<&String> {
    view.edits.iter().find_map(|edit| match &edit.op {
        cortexkit_role_compaction::view::EditOp::Cut { through } => Some(through),
        _ => None,
    })
}

/// The message an edit names, other than a cut's: a drop's or replace's entry, or the
/// entry an insert goes before. An insert at the start names none.
fn edit_names(op: &EditOp) -> Option<&String> {
    match op {
        EditOp::Drop { mid, .. } | EditOp::Replace { mid, .. } => Some(mid),
        EditOp::Insert {
            at: InsertAt::Before(mid),
            ..
        } => Some(mid),
        _ => None,
    }
}

/// The first edit of `view` that names an entry at or before its own cut, as its
/// zero-based position in `edits` and the entry's id: a drop or replace of such an
/// entry, or an insert before one. The cut hides those entries, so the runner doesn't
/// apply such a view ([`edit_before_cut_refusal`]). An insert at the start is the
/// summary every cut view carries, and an insert before the first entry after the cut
/// lands after it, so neither counts. `position` gives an entry's ordinal on the
/// session's active path, `None` for one it can't place, which this check leaves to the
/// others (`unknown_message`). `None` when the view has no cut or nothing names such an
/// entry.
pub fn edit_before_cut(
    view: &View,
    mut position: impl FnMut(&str) -> Option<u64>,
) -> Option<(usize, String)> {
    let through = position(cut_through(view)?)?;
    view.edits.iter().enumerate().find_map(|(index, edit)| {
        let mid = edit_names(&edit.op)?;
        position(mid)
            .is_some_and(|at| at <= through)
            .then(|| (index, mid.clone()))
    })
}

/// The refusal of a view an edit of which names an entry at or before its own cut
/// ([`edit_before_cut`]): `edit_before_cut`, with `index`, that edit's zero-based
/// position in `edits`, and `mid`, the entry it names (compaction contract W6.5).
pub fn edit_before_cut_refusal(index: usize, mid: &str) -> ViewRefusal {
    ViewRefusal::EditBeforeCut {
        index: index as u64,
        mid: mid.to_owned(),
    }
}

/// The first edit of `view` that names a message outside the window `entries` are
/// ([`window_edits`]), as its zero-based position in `edits` and the message's id.
pub fn first_outside(
    view: &View,
    entries: &[Entry],
    window: Option<&WindowBase>,
) -> Option<(usize, String)> {
    let base = window?;
    let present: HashSet<&str> = entries.iter().map(|entry| entry.mid.as_str()).collect();
    view.edits.iter().enumerate().find_map(|(index, edit)| {
        let mid = match &edit.op {
            EditOp::Cut { through } if *through == base.through => return None,
            EditOp::Cut { through } => through,
            op => edit_names(op)?,
        };
        (!present.contains(mid.as_str())).then(|| (index, mid.clone()))
    })
}

/// The refusal of a view that breaks rule MV7 on a session moved here ([`Moved`]): it has
/// no cut, or its cut lies before the move's own ([`Views::reaches_the_move`]). This is the
/// one place it is built: `cut_before_move` (compaction contract W6.5), naming the message
/// the move's cut goes through.
pub const CUT_BEFORE_MOVE_REFUSAL: fn(&Moved) -> ViewRefusal = |moved| ViewRefusal::CutBeforeMove {
    moved_through: moved.through.clone(),
};

/// The refusal of a view without a cut, or with one before `border`, on a session whose
/// closed messages are in sealed files: `cut_before_move`, naming the border's message (the
/// compaction contract's rule SH5).
pub fn cut_before_border(border: &Border) -> ViewRefusal {
    ViewRefusal::CutBeforeMove {
        moved_through: border.mid.clone(),
    }
}

/// The refusal of a view that has no cut, or an earlier one, than the newest message that the
/// host's own compaction replaces (compaction contract M3, W6.5).
pub fn cut_before_host_compaction(compacted: &HostCompacted) -> ViewRefusal {
    ViewRefusal::CutBeforeHostCompaction {
        compacted_through: compacted.through.mid.clone(),
    }
}

/// While the host compacts by itself, a view may only put messages in front, and only when
/// the provider said that it would (`head`; compaction contract S8).
fn only_puts_in_front(view: &View, head: bool) -> Result<(), ViewRefusal> {
    let other = view.edits.iter().position(|edit| {
        !matches!(
            edit.op,
            EditOp::Insert {
                at: InsertAt::Start,
                ..
            }
        )
    });
    match other {
        Some(index) => Err(ViewRefusal::UnsupportedEdit {
            index: index as u64,
        }),
        None if !head => Err(ViewRefusal::UnsupportedEdit { index: 0 }),
        None => Ok(()),
    }
}

/// The refusal of `view` when the session's history holds a stretch whose part numbers
/// can't be placed, and the view doesn't cut through `unknown_through`, the newest message
/// of that stretch holding a numbered part, or a later message of `entries` read as
/// `window` says: `cut_before_numbers` (compaction contract T11, W6.5). Such a view would
/// render an entry of the stretch, whose parts have no number to show. A view with no cut
/// is refused; a cut whose message the entries don't hold is left to the check over the
/// whole transcript ([`Fit::Outside`]), as is every check needing what lies before a
/// window. The view library leaves this check to the runner.
pub fn cut_before_numbers(
    view: &View,
    entries: &[Entry],
    window: Option<&WindowBase>,
    unknown_through: Option<&str>,
) -> Option<ViewRefusal> {
    let unknown = unknown_through?;
    let refusal = || ViewRefusal::CutBeforeNumbers {
        unknown_through: unknown.to_owned(),
    };
    let Some(through) = cut_through(view) else {
        return Some(refusal());
    };
    match (
        ordinal_of(entries, window, through),
        ordinal_of(entries, window, unknown),
    ) {
        (Some(cut), Some(unknown)) if cut < unknown => Some(refusal()),
        _ => None,
    }
}

/// The ordinal of message `mid` in `entries`, read as `window` says: the window's own
/// base entry, which the window starts after, included. `None` when neither holds it.
fn ordinal_of(entries: &[Entry], window: Option<&WindowBase>, mid: &str) -> Option<u64> {
    window
        .filter(|base| base.through == mid)
        .map(|base| base.ordinal)
        .or_else(|| {
            entries
                .iter()
                .find(|entry| entry.mid == mid)
                .map(|entry| entry.ordinal)
        })
}

/// Whether a cut through message `through` lies before the cut of `moved`, the move that
/// brought the session here, on `entries` read as `window` says. When `entries` don't hold
/// the move's cut, it lies before a window, or a revert removed it and every entry left
/// is numbered above its checkpoint: no cut lies before it then.
pub fn cut_before_move(
    entries: &[Entry],
    window: Option<&WindowBase>,
    through: &str,
    moved: &Moved,
) -> bool {
    match (
        ordinal_of(entries, window, through),
        ordinal_of(entries, window, &moved.through),
    ) {
        (Some(cut), Some(move_cut)) => cut < move_cut,
        _ => false,
    }
}

/// Whether `view`'s edits apply to `entries`, read as `window` says (their shape:
/// every message, part, anchor and field they name) and keep the provider rules.
///
/// The view library's `plan_view` checks the shape, rule PR6 (its `check_final_turn`: the
/// newest entry with parts keeps its last tool call, or one of its parts, and no cut
/// reaches it) and the signed-part rule PR2, which it lets a view with `new_signed:
/// "strip"` meet by leaving out the newer signed parts its edits invalidate. Over a window,
/// a `built_through` message the window doesn't hold grants nothing, as a message off the
/// active path grants nothing in the library. That costs nothing in practice: the cut a
/// window starts after was made by the provider over messages it had already indexed, so
/// a later view's `built_through` lies after that cut whenever it is still on the active
/// path. And refusing is always allowed where stripping is.
///
/// `floor` is the session's signed floor as the library's checks take it
/// ([`crate::runner::signed_floor::check_floor`]): signed parts at or before it count as
/// already left out, so a view is never refused for keeping one (compaction contract W3.5).
fn fits(
    view: &View,
    entries: &[Entry],
    window: Option<&WindowBase>,
    rules: &ProviderRules,
    floor: Floor<'_>,
) -> Result<(), Fit> {
    fits_at(PLAN_VERSION, view, entries, window, rules, floor)
}

fn fits_at(
    version: u32,
    view: &View,
    entries: &[Entry],
    window: Option<&WindowBase>,
    rules: &ProviderRules,
    floor: Floor<'_>,
) -> Result<(), Fit> {
    let edits = window_edits(view, entries, window).map_err(Fit::Outside)?;
    let planning = planning_view(view, edits);
    plan_view_at(version, entries, &planning, rules, floor)
        .unwrap_or_else(|| plan_view(entries, &planning, rules, floor))?;
    Ok(())
}

/// Whether `view` lets a request leave out the signed parts its edits invalidate in
/// entries newer than its `built_through` message (`new_signed: "strip"`, W6.1). Any other
/// value grants nothing, as if absent.
pub fn strips_new_signed(view: &View) -> bool {
    view.new_signed.as_deref() == Some("strip")
}

/// Whether `view` has a `replace` of part `part` of message `mid`.
fn replaces(view: &View, mid: &str, part: &str) -> bool {
    view.edits.iter().any(
        |edit| matches!(&edit.op, EditOp::Replace { mid: m, part: p, .. } if m == mid && p == part),
    )
}

/// `view` without any `replace` of part `part` of message `mid`, every other edit kept in
/// its order and with its `since`: what a view renders while that part is skipped
/// ([`RenderFallback::Skip`]). Sealed again over the edits it keeps, as
/// [`planning_view`] is.
pub fn without_replaces(view: &View, mid: &str, part: &str) -> View {
    let edits: Vec<Edit> = view
        .edits
        .iter()
        .filter(|edit| {
            !matches!(&edit.op, EditOp::Replace { mid: m, part: p, .. } if m == mid && p == part)
        })
        .cloned()
        .collect();
    planning_view(view, Cow::Owned(edits))
}

/// `view` with `edits`, its edits as the view library takes them over the entries read
/// ([`window_edits`]), for the library's view-aware planning (`plan_view`). That planning
/// checks a view's checksum before anything else, and over a window the edits differ from
/// the view's own, so the view is sealed again over them with its `built_through` and
/// `new_signed` kept. The runner checked the view's own checksum when it arrived.
pub fn planning_view(view: &View, edits: Cow<'_, [Edit]>) -> View {
    View::seal_with_policy(
        view.version,
        edits.into_owned(),
        view.built_through.clone(),
        view.new_signed.clone(),
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod render_failed_tests;
