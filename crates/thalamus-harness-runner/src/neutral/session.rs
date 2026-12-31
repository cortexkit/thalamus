//! A session's compaction as the runner runs it: Setup, the notice after each durable
//! write, the ride before a step's request, the views the provider hands over, and the
//! plan each step renders from.
//!
//! The session's entries come from the caller, mapped from the host's own store
//! (`super::opencode2`, `super::pi`) and numbered; this module keeps only the provider
//! state (`super::store`).
//!
//! No provider call is made while this module holds a session's lock: the provider
//! reads the session (`session.entries`) and hands views over (`session.apply_view`)
//! while it answers a Setup, a notice or a ride, and serving those takes the same lock.
//! So each operation loads the state, decides, releases the lock, calls, and takes the
//! lock again to record the answer.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use crate::neutral::reply_text::PLAN_VERSION;
use cortexkit_role_compaction::notice::{Conditions, Event};
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::ride::RideRequest;
use cortexkit_role_compaction::rules::ProviderRules;
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::tokens::SurfaceTokens;
use cortexkit_role_compaction::wire::Refusal;
use serde_json::Value;

use super::notices::{After, Named};
use super::plan::HostPlan;
use super::provider::{self, Route, SetupOutcome};
use super::rides::Before;
use super::setup::Session;
use super::store::{CompactionStore, KeptRefusal, Loaded, Stored};
use super::views::{FailedAt, Marker, RenderFallback, Rendered, Views};
use cortexkit_role_compaction::view::AppliedView;

/// How many of a session's latest model requests are kept to attribute replies by. A
/// reply is attributed in the notice that follows its step, long before this many more
/// requests are rendered.
const RENDERED_KEPT: usize = 16;

/// How long the runner waits for a marker it asked its host for before asking again.
const MARKER_RETRY_MS: u64 = 10 * 60_000;

/// How many statement stamps one store write reserves for a session
/// ([`Compaction::next_statement_seq`]). A restart skips what was left of the block.
const STATEMENT_SEQ_BLOCK: u64 = 1_000;

/// The largest statement stamp the wire carries: every JSON reader holds an integer up
/// to this exactly.
const STATEMENT_SEQ_MAX: u64 = (1 << 53) - 1;

/// A new statement epoch (compaction contract W3.5): 128 random bits in hex, minted for
/// each Setup and never stored. A provider drops a notice or ride whose epoch isn't the
/// one its latest Setup carried, which is how a statement built before a restart or a
/// store restore can't reach it as if it were current.
fn new_statement_epoch() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 16];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// An entry in compact form for a provider that declares `speaks_for` and `host_parts`.
pub(crate) fn compact_entry(entry: &Entry, speaks_for: bool, host_parts: bool) -> Entry {
    let entry = super::host_parts_as_declared(std::slice::from_ref(entry), host_parts);
    let compact = cortexkit_role_compaction::read::Detail::Compact;
    super::read::form(&entry[0], &compact, None, speaks_for)
}

/// A session's statement stamps reserved in the store and not used yet: `next` up to and
/// including `through`.
#[derive(Clone, Copy, Debug)]
struct StampRange {
    next: u64,
    through: u64,
}

/// When the daemon's catalog was read for a provider's capability, and whether it listed
/// it; `None` when that read failed.
type Declared = (std::time::Instant, Option<bool>);

use super::views::{cut_before_move, cut_through, Fit, InstallRefusal, Moved, WindowBase};

pub mod fill;
pub mod mapped;
mod omitted;
pub mod prompt_view;
pub mod timing;
use fill::StepFills;
use timing::span;

/// The plan's compaction item, frozen with the session: the provider module, the
/// session's role (`preset`, which llm-runner requires and Setup carries unchanged),
/// and the provider's own parameters. `composition` is the plan's tool composition,
/// sent along when the runner fetches step-transform providers' declarations (the
/// hooks they serve).
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Item {
    pub provider: String,
    pub preset: String,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub params: serde_json::Map<String, Value>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub composition: serde_json::Map<String, Value>,
}

impl Item {
    /// Whether a plan change replaces the provider or the session's role, which the
    /// runner refuses for a live session: its provider state belongs to that pair.
    pub fn fixed_members_differ(&self, other: &Item) -> bool {
        self.provider != other.provider
            || self.preset != other.preset
            || self.params != other.params
    }
}

/// What the runner knows about a session that its compaction needs.
#[derive(Clone, Debug)]
pub struct Facts {
    /// The session's harness, kept only in memory for diagnostics, never sent in Setup.
    pub harness: String,
    /// Whether the provider can have its own work done: a host this runner has can start its
    /// child sessions (the session's own host, or the one Setup names), or the session is a
    /// person's own chat and the app answers its questions. Kept only in memory, never sent in
    /// Setup or stored.
    pub child_sessions_available: bool,
    /// The plan's compaction item: the provider module and the preset, the session's
    /// role (`head`, `worker`), passed to Setup unchanged.
    pub provider: String,
    pub preset: String,
    pub model: ModelRef,
    pub preserved_reasoning: Option<bool>,
    pub media: Option<cortexkit_role_compaction::media::MediaLimits>,
    pub context_window: u64,
    pub output_reserve: u64,
    /// The token counts of the system text and tool definitions the runner handed the
    /// host for the session's newest request, sent on notices only. The host renders
    /// them into the provider's request, so they are estimates.
    pub surface: Option<SurfaceCounts>,
    /// Persistent notes the next request renders, estimated at four UTF-8 bytes a
    /// token. Cleared turn reminders are excluded. Only notices use this count.
    pub notes_tokens: Option<u64>,
    /// The fill of each step whose usage isn't how full the window was, read from the
    /// host rows the session's entries were mapped from ([`fill`]). Empty, every step's
    /// usage is its fill reading.
    pub fills: StepFills,
    /// Whether the session's auth plugin reports its prompt cache touches to the runner,
    /// whose clock can then prove the cache expired: Setup lists `cache_expired` only
    /// then (`super::rides::detects`).
    pub detects_cache_expiry: bool,
    /// Whether the session's host names each request's account before the runner plans
    /// it (Claude Code's gateway), so Setup lists `account_change` and a step whose
    /// account differs from the previous request's rides.
    pub detects_account_change: bool,
    /// The harness Setup names for the sessions the provider creates for this session's
    /// work (`child_harness`, W5.1), when the session's own host can't create them.
    pub child_harness: Option<String>,
    /// Whether the session's host compacts by itself, which Setup says (`host_can_compact`).
    pub host_can_compact: bool,
    /// Whether every request of the session is planned behind its Setup, one after the other,
    /// as in a person's own app. Then a view that the provider hands over while Setup is open
    /// is always in time for the request at hand.
    pub requests_follow_setup: bool,
    /// The session's signed floor its requests render under
    /// ([`crate::runner::signed_floor`]): every plan leaves out the signed parts at or
    /// before it on a route that binds them, and every view is checked under it. It
    /// applies whether or not the history holds its entry: a floor whose entry is off the
    /// history covers nothing, and it applies again the moment that entry is back.
    pub signed_floor: Option<crate::runner::signed_floor::Floor>,
    /// The signed floor Setup and conditions name to a provider that declared
    /// `compaction-signed-floor/v1`: [`Self::signed_floor`] while the session's history
    /// line holds its entry, none while it doesn't (compaction contract W3.5,
    /// [`crate::runner::signed_floor::reported`]). The two differ on purpose and must not
    /// be merged: the provider takes what it is told literally, so it must never be told of
    /// a floor through an entry the history lacks, while rendering keeps the floor so it
    /// applies again, with no write, when the entry returns.
    pub reported_floor: Option<crate::runner::signed_floor::Floor>,
    /// When the session's history holds a stretch whose part numbers can't be placed
    /// (`crate::runner::store::number_unknown`): the newest of its messages holding a part
    /// of a numbered kind. Every view must cut through it or a later message (compaction
    /// contract T11), else it is refused `cut_before_numbers`
    /// ([`super::views::cut_before_numbers`]).
    pub unknown_through: Option<String>,
    /// The message number after which a reply keeps its own section signs
    /// (`SessionRecord::signs_after`).
    pub signs_after: Option<u64>,
}

/// The token counts of a request's system text and tool definitions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SurfaceCounts {
    pub system: u64,
    pub tools: u64,
}

#[cfg(any(test, feature = "test-seams"))]
std::thread_local! {
    pub(crate) static SURFACE_COUNT_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl SurfaceCounts {
    /// Count the system text and sum the offered tools' individual counts with the
    /// session model's tokenizer family. `None` when that family isn't built in.
    pub fn count(model: &ModelRef, system: &str, tools: &Value) -> Option<Self> {
        #[cfg(any(test, feature = "test-seams"))]
        SURFACE_COUNT_CALLS.with(|calls| calls.set(calls.get() + 1));
        let family = super::counts::TokenFamily::for_model(model);
        Some(Self {
            system: family.count(system)?,
            tools: tools
                .as_array()
                .into_iter()
                .flatten()
                .map(|tool| tool_tokens_for(Some(&family), tool).count)
                .sum(),
        })
    }
}

/// The tool definition offered to the model, without the stored registration metadata.
/// A missing description is an empty string; a missing input schema is an empty object.
pub fn offered(tool: &Value) -> Value {
    serde_json::json!({
        "name": tool["name"],
        "description": tool.get("description").cloned().unwrap_or_else(|| Value::from("")),
        "input_schema": tool.get("input_schema").cloned().unwrap_or_else(|| serde_json::json!({})),
    })
}

/// Count only the offered definition's compact JSON with the session model's family.
/// No recorded model or an unavailable tokenizer uses four bytes per token, marked as an estimate.
/// Provider framing is not measured, so tokenizer counts are estimates too.
pub fn tool_tokens(
    model: Option<&ModelRef>,
    tool: &Value,
) -> cortexkit_role_llm_runner::plan_view::ToolTokens {
    tool_tokens_for(
        model.map(super::counts::TokenFamily::for_model).as_ref(),
        tool,
    )
}

fn tool_tokens_for(
    family: Option<&super::counts::TokenFamily>,
    tool: &Value,
) -> cortexkit_role_llm_runner::plan_view::ToolTokens {
    use cortexkit_role_llm_runner::plan_view::ToolTokens;
    let text = offered(tool).to_string();
    ToolTokens::estimate(
        family
            .and_then(|family| family.count(&text))
            .unwrap_or((text.len() / 4) as u64),
    )
}

impl Facts {
    fn serving_route(&self) -> (String, String, String) {
        (
            self.provider.clone(),
            self.model.provider.clone(),
            self.model.model.clone(),
        )
    }

    fn serving_route_matches(&self, route: &(String, String, String)) -> bool {
        route.0 == self.provider && route.1 == self.model.provider && route.2 == self.model.model
    }

    fn media_for(&self, setup: &super::store::SetupState) -> bool {
        setup
            .media_route
            .as_ref()
            .is_some_and(|route| self.serving_route_matches(route))
    }

    fn project_media(&self, mut conditions: Conditions, declared: bool) -> Conditions {
        conditions.rules = conditions
            .rules
            .with_media_limits(self.media.clone(), declared);
        conditions
    }

    pub(crate) fn rules(&self) -> ProviderRules {
        super::setup::rules(&self.model.model, self.preserved_reasoning)
    }

    /// The highest part number that `entries` give up to [`Self::signs_after`], for a host,
    /// which knows a part by its number: [`super::plan::HostPlan::signs_above`].
    fn signs_above(&self, entries: &[Entry]) -> Option<u64> {
        let after = self.signs_after?;
        let earlier = &entries[..entries.partition_point(|entry| entry.ordinal <= after)];
        let mut tags = earlier
            .iter()
            .rev()
            .flat_map(|entry| entry.parts.iter().rev().filter_map(|part| part.tag));
        Some(tags.next().unwrap_or(0))
    }

    fn floor(&self) -> Option<&crate::runner::signed_floor::Floor> {
        self.signed_floor
            .as_ref()
            .filter(|floor| floor.strips(Some(&self.model.model)))
    }

    /// A legacy floor adopts the new view's binding rule only when that view takes
    /// effect. Validate candidates against the floor they would actually render with.
    pub(crate) fn check_floor_for_view(
        &self,
        rules: &ProviderRules,
    ) -> cortexkit_compaction_view::rules::Floor<'_> {
        let floor = self.signed_floor.as_ref().filter(|floor| {
            if floor.signed_parts.is_none() {
                crate::runner::signed_floor::strips_under(rules)
            } else {
                floor.strips(Some(&self.model.model))
            }
        });
        crate::runner::signed_floor::check_floor(floor)
    }

    pub(crate) fn promoted_floor(
        &self,
        rules: &ProviderRules,
    ) -> Option<crate::runner::signed_floor::Floor> {
        self.signed_floor.as_ref()?.promoted(rules)
    }

    fn floor_after_promotion<'a>(
        &'a self,
        promoted: Option<&'a crate::runner::signed_floor::Floor>,
    ) -> Option<&'a crate::runner::signed_floor::Floor> {
        match promoted {
            Some(floor) => floor.strips(Some(&self.model.model)).then_some(floor),
            None => self.floor(),
        }
    }

    /// The session's conditions for a notice or ride over `entries`, its numbered
    /// entries. `last_prompt_tokens` is the prompt size of the newest request with a
    /// measured one: the fill reading of the newest assistant entry that has one
    /// ([`StepFills::reading`]), not its billed usage, which can sum more than one run of
    /// its request. It is how the provider measures how full the window is.
    ///
    /// `last_prompt_view` names the view the request behind that reading was rendered
    /// with, as `steps`, the session's latest step answers, record it
    /// ([`prompt_view::Recent::view_of`]), so the provider can tell a reading taken before
    /// its newest view from one taken under it. It is left out when no recorded step
    /// answered that request (a restart since): the view applied now may be a later one.
    ///
    /// A session moved here (`moved`) counts only replies after its move: a reply from
    /// before it measured a request another host sent, over history the provider's
    /// first view has since cut, so until one arrives it sends no measurement.
    ///
    /// The session's signed floor goes on them only for a provider that declared
    /// `compaction-signed-floor/v1` at its latest Setup (`floor_declared`, compaction
    /// contract W1.4).
    fn conditions(
        &self,
        entries: &[Entry],
        moved: Option<&Moved>,
        steps: &prompt_view::Recent,
        floor_declared: bool,
    ) -> Conditions {
        let mut conditions = Conditions::new(
            self.model.clone(),
            self.context_window,
            self.output_reserve,
            self.rules(),
        );
        if let Some(floor) = self.reported_floor() {
            conditions = conditions.with_signed_floor(floor.contract(), floor_declared);
        }
        let own = moved
            .and_then(|moved| entries.iter().position(|entry| entry.mid == moved.through))
            .map_or(entries, |at| &entries[at + 1..]);
        let reading = own
            .iter()
            .rev()
            .find_map(|entry| Some((entry.ordinal, self.fills.reading(entry)?)));
        let Some((ordinal, tokens)) = reading else {
            return conditions;
        };
        let conditions = conditions.with_last_prompt_tokens(tokens);
        match steps.view_of(ordinal) {
            Some(view) => conditions.with_last_prompt_view(view),
            None => conditions,
        }
    }

    /// A notice's conditions: [`Self::conditions`], the newest request's system-text
    /// and tool-definition counts, and the persistent notes the next request carries.
    /// A declaring provider gets notes separately; others get them in the system
    /// count. All are inexact because the host renders them. A ride request (the runner
    /// asking the provider for a new view just before a model request) omits all three.
    fn notice_conditions(
        &self,
        entries: &[Entry],
        moved: Option<&Moved>,
        steps: &prompt_view::Recent,
        floor_declared: bool,
        notes_declared: bool,
    ) -> Conditions {
        let mut conditions = self.conditions(entries, moved, steps, floor_declared);
        if let Some(notes) = self.notes_tokens {
            conditions =
                conditions.with_notes_tokens(SurfaceTokens::new(notes, false), notes_declared);
        }
        match self.surface {
            Some(counts) => {
                let conditions =
                    conditions.with_tools_tokens(SurfaceTokens::new(counts.tools, false));
                if !notes_declared && self.notes_tokens.is_none() {
                    // An unknown note count also makes the legacy combined count
                    // unknown; the tool definitions remain independently countable.
                    return conditions;
                }
                conditions.with_system_tokens(SurfaceTokens::new(
                    counts.system.saturating_add(if notes_declared {
                        0
                    } else {
                        self.notes_tokens.unwrap_or(0)
                    }),
                    false,
                ))
            }
            None => conditions,
        }
    }

    /// What Setup describes; `floor_declared` says whether the provider declared
    /// `compaction-signed-floor/v1`, which the session's floor goes to only then.
    fn setup_session(&self, floor_declared: bool) -> Session<'_> {
        Session {
            preset: &self.preset,
            model: &self.model,
            preserved_reasoning: self.preserved_reasoning,
            context_window: self.context_window,
            output_reserve: self.output_reserve,
            detects_cache_expiry: self.detects_cache_expiry,
            detects_account_change: self.detects_account_change,
            child_harness: self.child_harness.as_deref(),
            host_can_compact: self.host_can_compact,
            signed_floor: self
                .reported_floor()
                .filter(|_| floor_declared)
                .map(crate::runner::signed_floor::Floor::contract),
        }
    }

    fn reported_floor(&self) -> Option<&crate::runner::signed_floor::Floor> {
        self.reported_floor.as_ref().filter(|floor| {
            floor
                .signed_parts
                .as_ref()
                .is_none_or(|rule| *rule != cortexkit_role_compaction::rules::SignedParts::None)
        })
    }
}

/// What a step renders with.
#[derive(Clone, Debug, PartialEq)]
pub struct StepPlan {
    pub plan: HostPlan,
    /// The last excluded message of this exact view, not a later applied view.
    pub cut: Option<String>,
    /// The version of the view the plan applies; `None` before the provider's first.
    pub view_version: Option<u64>,
    /// The render epoch the applied view was first served under: which version of the
    /// host's rules turned its edits into request bytes, kept so a view's requests keep
    /// their bytes when the rules change ([`super::views::Views::applied_render_epoch`]).
    pub render_epoch: u32,
    /// Whether the provider manages the session: its Setup answered `ready`, or a view
    /// is applied. A step on an unmanaged session must not reach the model (W1.3a).
    pub managed: bool,
    /// The runner's own estimate of the request the plan renders, in tokens, kept with
    /// the request ([`Compaction::rendered`]) so a later step can measure against it.
    pub estimate: u64,
    /// The size the step's own check gave the request, in tokens (the estimate anchored
    /// on what the provider measured), and the model's usable window it was held
    /// against: a request over it asks the provider for a view first.
    pub request_tokens: u64,
    pub usable_tokens: u64,
    /// Why the step asked the provider for a view before the request, when it did.
    pub rode: Vec<String>,
    /// Where the request's history first differs from the previous request's, when a new
    /// view applied at this step; `None` when the view stayed, so the request only appends.
    pub history: Option<HistoryChange>,
}

/// What the session's next model request renders, foretold before it is planned
/// ([`Compaction::next_render`]).
pub struct NextRender {
    pub plan: HostPlan,
    /// The version of the view it renders; `None` before the provider's first.
    pub view_version: Option<u64>,
    /// As [`StepPlan::history`] will say it.
    pub history: Option<HistoryChange>,
}

/// Where a request's history first differs from the one the session's previous request
/// sent, found where a new view applies. A prompt cache keeps the request's prefix up to
/// that difference at most, so a pending plan change can ride a request that keeps none
/// of the cached history (llm-runner §10.2 riding points).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryChange {
    /// The first difference is at or before the first history message: nothing cached
    /// after the system text and tools survives.
    pub from_first: bool,
    /// The plan items from the first difference to the plan's end. Each renders one
    /// message, and messages newer than the plan follow, so this is a lower bound on the
    /// message endings after the difference.
    pub items_after: usize,
    /// The ordinal of the transcript entry at the first difference, when it is one (not
    /// an inserted message).
    pub first_ordinal: Option<u64>,
}

/// [`HistoryChange`] between the plan of view `old` (what the previous request rendered)
/// and `plan`, the request's plan under view `new`, both over `entries`. A view that cuts
/// elsewhere changes the history from its first message: the cut's summary, or the first
/// message it keeps, comes first. Otherwise the old view is planned over the same entries
/// and the two plans are compared item by item. An old view that no longer plans says
/// nothing (no difference found), which never counts as a riding point.
#[allow(clippy::too_many_arguments)]
fn history_change(
    entries: &[Entry],
    old: Option<&cortexkit_role_compaction::view::View>,
    new: Option<&cortexkit_role_compaction::view::View>,
    plan: &HostPlan,
    plan_version: u32,
    window: Option<&super::views::WindowBase>,
    rules: &ProviderRules,
    floor: Option<&crate::runner::signed_floor::Floor>,
) -> HistoryChange {
    let from_first = HistoryChange {
        from_first: true,
        items_after: plan.items.len(),
        first_ordinal: plan.items.first().and_then(item_ordinal),
    };
    let cut = |view: Option<&cortexkit_role_compaction::view::View>| {
        view.and_then(super::views::cut_through).cloned()
    };
    if cut(old) != cut(new) {
        return from_first;
    }
    let Ok(before) = super::plan::host_plan(entries, old, plan_version, window, rules, floor)
    else {
        return HistoryChange {
            from_first: false,
            items_after: 0,
            first_ordinal: None,
        };
    };
    let at = plan
        .items
        .iter()
        .zip(&before.items)
        .position(|(after, before)| after != before)
        .unwrap_or(plan.items.len().min(before.items.len()));
    HistoryChange {
        from_first: at == 0 && plan.items.first() != before.items.first(),
        items_after: plan.items.len().saturating_sub(at),
        first_ordinal: plan.items.get(at).and_then(item_ordinal),
    }
}

fn item_ordinal(item: &cortexkit_compaction_view::render::PlanItem) -> Option<u64> {
    match item {
        cortexkit_compaction_view::render::PlanItem::Entry { ordinal, .. } => Some(*ordinal),
        _ => None,
    }
}

/// What a host's own compaction writes when it runs ([`Compaction::marker_to_write`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MarkerWrite {
    /// The runner asked for no marker: the host's compaction is refused.
    None,
    /// The marker the runner asked for, at the applied view's cut.
    Write(Marker),
    /// The marker the runner asked for, whose cut the applied view no longer has: the
    /// host's compaction is refused, and the marker forgotten
    /// ([`Compaction::forget_marker`]).
    Stale(Marker),
}

/// What [`Compaction::on_provider_reads`] tells: a session's ref.
pub type ProviderReads = Arc<dyn Fn(&str) + Send + Sync>;

type DeclarationProbe = Arc<tokio::sync::Mutex<Option<(tokio::time::Instant, Option<bool>)>>>;

#[derive(Clone, Default)]
struct UnknownDeclarations {
    media: bool,
    attribution: bool,
    render_failed: bool,
    refreshing: Arc<tokio::sync::Mutex<()>>,
}

pub struct Compaction {
    pub store: CompactionStore,
    away: crate::absent::AwayClock,
    locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Sessions whose stored state this process has loaded once. A notice recorded as
    /// in flight by an earlier process was never answered to this one, so its events go
    /// with the next notice.
    recovered: Mutex<HashSet<String>>,
    /// Sessions with a write since their current step began reading the transcript
    /// ([`Self::step_begins`]) whose notice went nowhere, because no Setup had been
    /// answered yet ([`Self::owe_notice`]).
    declined: Mutex<HashSet<String>>,
    /// Sessions whose step had Setup answered `ready` after such a write. The step named
    /// only the entries it read to Setup, and nothing sends the notice the write left owed
    /// before the session's next write, so the runner takes each one
    /// ([`Self::take_set_up`]) and sends that notice itself.
    set_up: Mutex<HashSet<String>>,
    /// The entries mapped from each session's window, kept for its next request.
    mapped: mapped::MappedWindows,
    /// The token counts pages and notices carry, kept so each entry is counted once.
    counts: super::counts::Cache,
    /// The view each session's latest step answers rendered with, which names the view
    /// behind the prompt size a notice or ride reports ([`prompt_view`]).
    steps: prompt_view::RenderedSteps,
    /// When the session's latest requests that did not ask the module were rendered
    /// ([`Self::request_unasked`]).
    unasked: prompt_view::UnaskedRequests,
    pub(crate) plan_note_previews: crate::runner::plan_notes::Previews,
    /// Whether each compaction provider declares a capability read from the daemon's
    /// catalog between Setups, by provider and capability, and when the catalog said so
    /// ([`Self::declares`]).
    declared: Mutex<HashMap<(String, &'static str), Declared>>,
    declaration_probes: Mutex<HashMap<(String, &'static str), DeclarationProbe>>,
    unknown_declarations: Mutex<HashMap<String, UnknownDeclarations>>,
    /// Each session's statement stamps reserved and not used yet
    /// ([`Self::next_statement_seq`]). Absent for a session this process hasn't stamped a
    /// statement for: its range then starts above what the store reserved.
    statement_seqs: Mutex<HashMap<String, StampRange>>,
    /// The sessions whose Setup this process had answered `ready`, each with its local
    /// generation and whether that generation was sent as a wire epoch. A provider that
    /// doesn't declare statement order receives no epoch or stamp. Kept in memory only,
    /// so a session set up by an earlier process isn't
    /// here: its stored `ready` doesn't count ([`Self::load`]) and its next step calls
    /// Setup again, as the contract requires after a runner restart (S1, F3).
    setups: Mutex<HashMap<String, (String, bool)>>,
    /// Host-part support fixed by each session's Setup in this process, never stored.
    host_parts: Mutex<HashMap<String, bool>>,
    host_frames: Mutex<HashMap<String, super::HostFrameDeclarations>>,
    /// Whether each session's provider declared at its Setup in this process that it takes
    /// entries whose part numbers can't be placed, served without them
    /// (`compaction-numbers-unknown/v1`). Never stored: the contract has the runner read
    /// the declaration at every Setup, and a session set up by an earlier process is set
    /// up again before its provider reads.
    numbers_unknown: Mutex<HashMap<String, bool>>,
    omitted: omitted::Declarations,
    /// Told a session's ref just before a Setup or a ride goes to its provider, which then
    /// reads the session's history: the background fill that writes the part numbers of
    /// a session's old messages ([`crate::runner::compaction::number_fill`]) takes that
    /// session next, ahead of the others waiting for it.
    provider_reads: std::sync::RwLock<Option<ProviderReads>>,
    /// The sessions owed a notice even when nothing changed ([`Self::wake`]). Kept in
    /// memory only: after a restart the provider sets the session up and reads it again
    /// anyway.
    wakes: Mutex<HashSet<String>>,
    /// Applied views removed because their named transcript no longer fits, this run.
    dropped_applied_views: std::sync::atomic::AtomicU64,
    /// Set by tests that compare requests built from kept entries with requests built
    /// afresh, on the runner that builds them afresh: the view library's plan is then
    /// also run again rather than taken from the estimate.
    #[cfg(any(test, feature = "test-seams"))]
    fresh: std::sync::atomic::AtomicBool,
}

impl Compaction {
    /// Free the memory the session's kept window takes if the session hasn't read it for
    /// `unused_for`.
    pub(crate) fn let_go(&self, session_ref: &str, unused_for: std::time::Duration) {
        self.mapped.let_go(session_ref, unused_for);
    }

    /// Whether the session's latest model request was rendered under the view applied now, and
    /// no newer view waits. Read from the store, so it's known after a restart as well.
    pub(crate) fn last_request_under_applied(&self, session_ref: &str) -> Result<bool, String> {
        let stored = self.read(session_ref)?;
        let applied = stored.views.applied_name();
        // A recorded request with no view is a match before the first view
        // applies. No recorded request at all is never evidence of a match.
        Ok(stored.views.pending.is_none()
            && stored
                .requests
                .last()
                .is_some_and(|last| last.view == applied))
    }

    pub fn new(store: CompactionStore) -> Self {
        Self {
            store,
            away: Default::default(),
            locks: Mutex::new(HashMap::new()),
            recovered: Mutex::new(HashSet::new()),
            declined: Mutex::new(HashSet::new()),
            set_up: Mutex::new(HashSet::new()),
            mapped: mapped::MappedWindows::default(),
            counts: super::counts::Cache::default(),
            steps: prompt_view::RenderedSteps::default(),
            unasked: prompt_view::UnaskedRequests::default(),
            plan_note_previews: Default::default(),
            declared: Mutex::new(HashMap::new()),
            declaration_probes: Mutex::new(HashMap::new()),
            unknown_declarations: Mutex::new(HashMap::new()),
            statement_seqs: Mutex::new(HashMap::new()),
            setups: Mutex::new(HashMap::new()),
            host_parts: Mutex::new(HashMap::new()),
            host_frames: Mutex::new(HashMap::new()),
            numbers_unknown: Mutex::new(HashMap::new()),
            omitted: Default::default(),
            provider_reads: std::sync::RwLock::new(None),
            wakes: Mutex::new(HashSet::new()),
            dropped_applied_views: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(test, feature = "test-seams"))]
            fresh: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// The entries mapped from each session's window ([`mapped`]).
    pub fn mapped(&self) -> &mapped::MappedWindows {
        &self.mapped
    }

    /// Report invalidated applied views without changing how a session recovers from one.
    pub fn dropped_applied_views(&self) -> u64 {
        self.dropped_applied_views
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn count_dropped_applied_view(&self) {
        self.dropped_applied_views
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// How many sessions' applied views render without one part's replaces, because a
    /// host couldn't render them (`views_with_skipped_edits` in health).
    pub fn views_with_skipped_edits(&self) -> usize {
        self.store.views_with_skipped_edits()
    }

    /// Tell `hook` each session a Setup or a ride is about to go to the provider of.
    pub fn on_provider_reads(&self, hook: ProviderReads) {
        *self
            .provider_reads
            .write()
            .unwrap_or_else(|p| p.into_inner()) = Some(hook);
    }

    /// A Setup or a ride is about to go to `session_ref`'s provider.
    fn provider_reads(&self, session_ref: &str) {
        let hook = self
            .provider_reads
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if let Some(hook) = hook {
            hook(session_ref);
        }
    }

    /// Owe `session_ref`'s provider one notice even when nothing changed since the last
    /// one it received. The compaction contract allows exactly this one: after the runner
    /// refused one of the provider's reads as one to ask again, once it can answer, it
    /// sends the session's next notice (the next `seq`, its newest entry, the same
    /// conditions and applied view, no entries and no events), through the one-at-a-time
    /// path every notice takes, so the provider reads again. The notice goes with the
    /// session's next notice pass, which the caller starts.
    pub fn wake(&self, session_ref: &str) {
        self.wakes
            .lock()
            .expect("wakes")
            .insert(session_ref.to_owned());
    }

    /// Build every request afresh: map every message of the window again, and run the
    /// view library's plan for the request even when the estimate already ran it. Tests
    /// compare requests built so with the ones built from kept work.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn build_afresh(&self) {
        self.mapped.set_fresh(true);
        self.fresh.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Whether a step may take its plan from the one its estimate ran.
    #[cfg(not(any(test, feature = "test-seams")))]
    fn reuses_plans(&self) -> bool {
        true
    }

    /// [`Self::reuses_plans`] in a test build, where a test can turn it off.
    #[cfg(any(test, feature = "test-seams"))]
    fn reuses_plans(&self) -> bool {
        !self.fresh.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn lock(&self, session_ref: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.locks
            .lock()
            .expect("compaction lock table")
            .entry(session_ref.to_owned())
            .or_default()
            .clone()
    }

    /// Whether the session's provider declared at its Setup in this process that it takes
    /// entries whose part numbers can't be placed
    /// (`cortexkit_role_compaction::COMPACTION_NUMBERS_UNKNOWN_PROVIDES`). Before this
    /// process sets the session up, it didn't.
    pub fn numbers_unknown_declared(&self, session_ref: &str) -> bool {
        self.numbers_unknown
            .lock()
            .expect("numbers unknown")
            .get(session_ref)
            .copied()
            .unwrap_or(false)
    }

    /// Record whether the session's provider takes entries whose part numbers can't be
    /// placed, as its Setup does, for tests that don't run one.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_numbers_unknown_declared_for_test(&self, session_ref: &str, declared: bool) {
        self.numbers_unknown
            .lock()
            .expect("numbers unknown")
            .insert(session_ref.to_owned(), declared);
    }

    fn host_parts_declared(&self, session_ref: &str) -> bool {
        // Before this process sends Setup, omit host-part facts. Omitting a fact does
        // not erase it from the provider's existing knowledge. Adding a host fact
        // later changes neither the entry checksum nor any part digest.
        self.host_parts
            .lock()
            .expect("host parts")
            .get(session_ref)
            .copied()
            .unwrap_or(false)
    }

    fn host_frames_declared(&self, session_ref: &str) -> super::HostFrameDeclarations {
        self.host_frames
            .lock()
            .expect("host frames")
            .get(session_ref)
            .copied()
            .unwrap_or_default()
    }

    /// The session's state, to be changed and saved ([`Self::save`]) under its lock.
    ///
    /// A Setup that an earlier process had answered doesn't count: the session reads as
    /// not set up until this process has its own Setup answered ([`Self::setups`]). The
    /// provider then holds an epoch this process never knew, and may have restarted too.
    fn load(&self, session_ref: &str) -> Result<Loaded, String> {
        let mut stored = self
            .store
            .load_to_change(session_ref)
            .map_err(|e| e.to_string())?;
        self.recover(session_ref, &mut stored)?;
        if stored.setup.ready
            && !self
                .setups
                .lock()
                .expect("setups")
                .contains_key(session_ref)
        {
            stored.setup.ready = false;
        }
        Ok(stored)
    }

    fn recover(&self, session_ref: &str, stored: &mut Loaded) -> Result<(), String> {
        let first = !self
            .recovered
            .lock()
            .expect("recovered set")
            .contains(session_ref);
        if first {
            if stored.outbox.in_flight {
                stored.outbox.answered(None);
                // Saved at once: an operation that changes nothing else saves nothing,
                // and a notice left in flight would hold back every later one.
                self.save(session_ref, stored)?;
            }
            self.recovered
                .lock()
                .expect("recovered set")
                .insert(session_ref.to_owned());
        }
        Ok(())
    }

    /// The session's state, only to be read.
    fn read(&self, session_ref: &str) -> Result<Stored, String> {
        self.store.load(session_ref).map_err(|e| e.to_string())
    }

    /// Store what changed of `stored` since it was loaded or last saved.
    fn save(&self, session_ref: &str, stored: &mut Loaded) -> Result<(), String> {
        self.store
            .save(session_ref, stored)
            .map_err(|e| e.to_string())
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn store_for_test(&self) -> &CompactionStore {
        &self.store
    }

    /// Count the session as set up by this process, as after a Setup to a provider that
    /// declares no statement order, for tests that start from state they stored
    /// themselves rather than from a Setup.
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn count_set_up_for_test(&self, session_ref: &str) {
        self.setups
            .lock()
            .expect("setups")
            .insert(session_ref.to_owned(), (new_statement_epoch(), false));
    }

    /// Stop rendering with the session's applied view, as a step does when the view stops
    /// fitting the transcript (an undo removed what it names), for tests that need it to
    /// happen at a moment no step can: while a turn holds a tool call, say.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn drop_applied_view_for_test(&self, session_ref: &str) {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref).unwrap();
        Arc::make_mut(&mut stored.views)
            .take_applied()
            .expect("the session has an applied view");
        self.count_dropped_applied_view();
        self.save(session_ref, &mut stored).unwrap();
    }

    /// Erase the session's provider state, raising its history-version floor past
    /// `served`, the newest version its record served.
    pub fn erase(&self, session_ref: &str, served: u64) -> Result<(), String> {
        self.forget_memory(session_ref);
        self.store.erase(session_ref).map_err(|e| e.to_string())?;
        self.store
            .raise_history_floor(session_ref, served.saturating_add(1))
            .map_err(|e| e.to_string())?;
        self.recovered
            .lock()
            .expect("recovered set")
            .remove(session_ref);
        Ok(())
    }

    /// Drop what this process keeps of the session in memory, but not its stored state.
    fn forget_memory(&self, session_ref: &str) {
        self.away.forget(session_ref);
        self.mapped.forget(session_ref);
        self.steps.forget(session_ref);
        self.unasked.forget(session_ref);
        self.statement_seqs
            .lock()
            .expect("statement stamps")
            .remove(session_ref);
        self.setups.lock().expect("setups").remove(session_ref);
        self.unknown_declarations
            .lock()
            .unwrap()
            .remove(session_ref);
        self.omitted.forget(session_ref);
    }

    /// The session came back to this computer in a move. What this process remembers is of the
    /// copy that stayed behind when it left, and its provider needs a new Setup.
    pub(crate) fn returned(&self, session_ref: &str) {
        self.forget_memory(session_ref);
        self.store.read_anew_after(session_ref, || ());
    }

    /// The first history version a new record of the session may take.
    pub fn history_floor(&self, session_ref: &str) -> Result<u64, String> {
        self.store
            .history_floor(session_ref)
            .map_err(|e| e.to_string())
    }

    /// A step's request is about to read the session's transcript: what Setup names from
    /// here on covers every write before now.
    pub fn step_begins(&self, session_ref: &str) {
        self.declined
            .lock()
            .expect("declined set")
            .remove(session_ref);
    }

    /// Whether a step had the session's Setup answered `ready` after a write whose notice
    /// went nowhere, since this was last asked. The notice that write left owed is then
    /// the caller's to send: no other write may come to send it.
    pub fn take_set_up(&self, session_ref: &str) -> bool {
        self.set_up.lock().expect("set-up set").remove(session_ref)
    }

    /// Have the session's next step call Setup again, though the provider answered one.
    /// A plan change that gave the session its provider can be put in effect only after
    /// the step that first set the provider up (a host that confirms an install once it
    /// has rendered the request). Until then the provider's own calls were refused, and a
    /// refused provider suspends its work until a later Setup answers `ready` (W2.5).
    pub async fn setup_again(&self, session_ref: &str) -> Result<(), String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        if !stored.setup.ready {
            return Ok(());
        }
        stored.setup.ready = false;
        self.save(session_ref, &mut stored)
    }

    /// Call Setup now. `entries` are the session's numbered entries, the ones a notice
    /// would be built from: Setup names the newest, and the notice after it carries only
    /// what is newer or changed since ([`Named`]). Unknown capabilities are omitted
    /// until a later catalog read confirms the provider can use them.
    ///
    /// The catalog is read the same way for `compaction-signed-floor/v1` before Setup is
    /// sent, since Setup itself carries the session's signed floor only to a provider that
    /// declares it; conditions follow the same answer until the next Setup.
    /// The separate note-count declaration is also read at each Setup and kept for
    /// notices until the next one; an unreadable catalog keeps the legacy combined count.
    ///
    /// A provider declaring `compaction-statement-seq/v1` gets a new statement epoch and
    /// the session's next statement stamp in Setup, the stamp taken where the applied
    /// view Setup names is read. Setup sets the provider's epoch and stamp, the stamp
    /// even when lower, which is what lets a session restored from an older store start
    /// again from the stamps that store kept. Every notice and ride until the next Setup
    /// carries this epoch ([`Self::statement_order`]). The epoch counts from when the
    /// answer is stored, under the session's lock: a statement built before that carries
    /// the epoch before it, and a provider that already took this Setup drops it.
    pub async fn setup(
        &self,
        session_ref: &str,
        facts: &Facts,
        route: &dyn Route,
        entries: &[Entry],
        now_ms: u64,
    ) -> Result<SetupOutcome, String> {
        self.setup_with_media(session_ref, facts, route, entries, now_ms, false)
            .await
    }

    pub(crate) async fn personal_fork_floor(
        &self,
        session_ref: &str,
        floor: Option<u64>,
    ) -> Result<(), String> {
        if let Some(floor) = floor {
            let _guard = self.lock(session_ref).lock_owned().await;
            if self.read(session_ref)?.views.import_tag_floor.is_none() {
                self.store
                    .seed_number_floor(session_ref, floor)
                    .map_err(|error| error.to_string())?;
            }
        }
        Ok(())
    }

    pub(crate) async fn personal_fork(
        &self,
        session_ref: &str,
        origin: Option<cortexkit_role_compaction::setup::ForkedFrom>,
        copied_marker: bool,
    ) -> Result<(), String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        if stored.views.personal_fork != origin
            || stored.views.personal_copied_marker != copied_marker
        {
            let views = Arc::make_mut(&mut stored.views);
            if views.applied.is_some() && (origin.is_some() || copied_marker) {
                views.personal_fork_consumed = true;
            }
            views.personal_fork = if views.personal_fork_consumed {
                None
            } else {
                origin
            };
            views.personal_copied_marker = copied_marker;
            self.save(session_ref, &mut stored)?;
        }
        Ok(())
    }

    async fn setup_personal_fork(
        views: &Views,
        route: &dyn Route,
        host_compacted: bool,
        entries: &[Entry],
    ) -> Result<Option<cortexkit_role_compaction::setup::ForkedFrom>, String> {
        if let Some(origin) = &views.personal_fork {
            if route
                .provides(cortexkit_role_compaction::COMPACTION_FORKS_PROVIDES)
                .await
                .unwrap_or(false)
            {
                return Ok(Some(origin.clone()));
            }
        } else if views.personal_copied_marker
            && host_compacted
            && views.waits_behind().is_some_and(|through| {
                let prefix = usize::try_from(through.ordinal)
                    .ok()
                    .and_then(|end| entries.get(..end));
                prefix.is_some_and(|prefix| {
                    prefix.last().is_some_and(|last| last.mid == through.mid)
                        && prefix
                            .iter()
                            .enumerate()
                            .all(|(i, entry)| entry.ordinal == i as u64 + 1)
                })
            })
        {
            // A copied marker with no provable origin stands as the app's own summary.
            // A provider that can read the messages before the marker can compact it as a new chat.
            return Ok(None);
        }
        if views.personal_copied_marker {
            return Err("the provider cannot manage the app's copied compaction marker".into());
        }
        Ok(None)
    }

    async fn setup_with_media(
        &self,
        session_ref: &str,
        facts: &Facts,
        route: &dyn Route,
        entries: &[Entry],
        now_ms: u64,
        refresh_media: bool,
    ) -> Result<SetupOutcome, String> {
        // The provider reads the session's history while it answers.
        self.provider_reads(session_ref);
        let stamped = self.statement_seq_declared(&facts.provider, route).await;
        let generation = new_statement_epoch();
        let host_parts = self
            .declares(
                &facts.provider,
                route,
                cortexkit_role_compaction::COMPACTION_HOST_PARTS_PROVIDES,
            )
            .await
            .unwrap_or(false);
        // Take a fresh answer on every Setup, including one after a provider restart.
        let single = route
            .provides(cortexkit_role_compaction::COMPACTION_HOST_FRAME_PROVIDES)
            .await
            .unwrap_or(false);
        let list = super::serve_host_frame_lists()
            && route
                .provides(cortexkit_role_compaction::COMPACTION_HOST_FRAMES_PROVIDES)
                .await
                .unwrap_or(false);
        let numbers_unknown = self
            .declares(
                &facts.provider,
                route,
                cortexkit_role_compaction::COMPACTION_NUMBERS_UNKNOWN_PROVIDES,
            )
            .await
            .unwrap_or(false);
        let sealed_history = self
            .declares(
                &facts.provider,
                route,
                cortexkit_role_compaction::COMPACTION_SEALED_HISTORY_PROVIDES,
            )
            .await
            .unwrap_or(false);
        let host_compacted = self
            .declares(
                &facts.provider,
                route,
                cortexkit_role_compaction::COMPACTION_HOST_COMPACTED_PROVIDES,
            )
            .await
            .unwrap_or(false);
        let personal_fork = {
            let views = self.views(session_ref)?;
            if views.personal_fork_consumed || views.applied.is_some() {
                None
            } else {
                Self::setup_personal_fork(&views, route, host_compacted, entries).await?
            }
        };
        let omission_setup = self.omitted.token(session_ref);
        let omitted_parts = self.omitted.project(session_ref, entries);
        let named = Named::of(&omitted_parts);
        let newest = named.newest().cloned();
        // Before a chat's first reply, the next request is planned here and takes a view that
        // was accepted while this Setup was open. Later on, a request can already be on its
        // way out, so nothing is promised.
        let no_reply_yet = !entries
            .iter()
            .any(|entry| entry.role == cortexkit_role_compaction::read::Role::Assistant);
        let (applied, sealed_through, compacted_through, statement_seq) = {
            let _guard = self.lock(session_ref).lock_owned().await;
            let views = &self.read(session_ref)?.views;
            let applied = views.applied_name();
            let compacted_through = views.waits_behind().filter(|_| host_compacted).cloned();
            let sealed_through = views.sealed_through().filter(|_| sealed_history);
            let statement_seq = stamped
                .then(|| self.next_statement_seq(session_ref))
                .transpose()?;
            (applied, sealed_through, compacted_through, statement_seq)
        };
        let signed_floor = route
            .provides(cortexkit_role_compaction::COMPACTION_SIGNED_FLOOR_PROVIDES)
            .await
            .unwrap_or_else(|error| {
                tracing::info!(target: "runner", session_ref, provider = %facts.provider, %error,
                    "the catalog couldn't say whether the compaction provider takes the signed floor; it isn't sent until the next Setup");
                false
            });
        use cortexkit_role_compaction as role;
        let media_declared = if refresh_media {
            Some(true)
        } else {
            self.setup_declaration(facts, route, role::COMPACTION_MEDIA_LIMITS_PROVIDES, true)
                .await
        };
        let view_in_setup = (no_reply_yet || facts.requests_follow_setup) && applied.is_none();
        let sends_fork = personal_fork.is_some();
        let mut request =
            super::setup::request(&facts.setup_session(signed_floor), applied, newest, now_ms);
        if view_in_setup {
            request = request.with_view_in_setup(true);
        }
        request = request.with_media_limits(facts.media.clone(), media_declared == Some(true));
        if let Some(through) = sealed_through {
            request = request.with_sealed_through(through);
        }
        if let Some(through) = compacted_through.filter(|_| personal_fork.is_none()) {
            request = request.with_host_compacted_through(through, true);
        }
        if let Some(origin) = personal_fork {
            request = request.with_forked_from(origin, true);
        }
        if let Some(seq) = statement_seq {
            request = request.with_statement_order(generation.clone(), seq, true)?;
        }
        if !facts.child_sessions_available {
            tracing::warn!(target: "runner", session = session_ref, harness = %facts.harness,
                "no hosted harness can start a session from a send, so the compaction provider's child sessions (summarizers) cannot start");
        }
        // Both calls leave the module with the session's lock released, as every call to
        // another module does here: that lock also orders the session's model steps. What
        // they answer is stored under the lock below.
        let ((outcome, left_to_host), declared, notes_declared, render_failed_declared) = tokio::join!(
            provider::setup_and_who_compacts(route, &request),
            self.setup_declaration(
                facts,
                route,
                role::COMPACTION_ENTRY_SPEAKS_FOR_PROVIDES,
                !refresh_media
            ),
            route.provides(cortexkit_role_compaction::COMPACTION_NOTES_TOKENS_PROVIDES),
            self.setup_declaration(
                facts,
                route,
                role::COMPACTION_RENDER_FAILED_PROVIDES,
                !refresh_media
            ),
        );
        if outcome == SetupOutcome::Away {
            self.away.waits(session_ref, &facts.provider);
        } else {
            self.away.answered(session_ref, &facts.provider);
        }
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        stored.setup.entry_speaks_for = declared == Some(true);
        self.host_parts
            .lock()
            .expect("host parts")
            .insert(session_ref.to_owned(), host_parts);
        self.host_frames.lock().expect("host frames").insert(
            session_ref.to_owned(),
            super::HostFrameDeclarations { single, list },
        );
        self.numbers_unknown
            .lock()
            .expect("numbers unknown")
            .insert(session_ref.to_owned(), numbers_unknown);
        stored.setup.signed_floor = signed_floor;
        stored.setup.sealed_history = sealed_history;
        stored.setup.host_compacted = host_compacted && !sends_fork;
        stored.setup.notes_tokens = notes_declared.unwrap_or_else(|error| {
            tracing::info!(target: "runner", session_ref, provider = %facts.provider, %error,
                "the catalog couldn't say whether the provider takes separate note counts; they stay in the system count until the next Setup");
            false
        });
        stored.setup.render_failed = render_failed_declared == Some(true);
        stored.setup.setup_refusal_causes = None;
        match &outcome {
            SetupOutcome::Ready => {
                stored.setup.ready = true;
                stored.setup.media_route =
                    (media_declared == Some(true)).then(|| facts.serving_route());
                stored.setup.failed_at_ms = None;
                stored.outbox.set_up(named);
                if stored.views.left_to_host != left_to_host {
                    tracing::info!(target: "compaction", session = session_ref, ?left_to_host,
                        "who compacts the session changed: the host while this is set, else the provider");
                    let dropped = Arc::make_mut(&mut stored.views).leave_to_host(left_to_host);
                    if let Some((version, refusal)) = dropped {
                        stored.outbox.event(Event::ViewRefused { version, refusal });
                    }
                }
                self.setups
                    .lock()
                    .expect("setups")
                    .insert(session_ref.to_owned(), (generation, stamped));
            }
            SetupOutcome::Refused(refusal) => {
                if let Some(detail) = &refusal.detail {
                    let causes = crate::runner::causes::origin_causes(detail, &facts.provider);
                    if !causes.is_empty() {
                        stored.setup.setup_refusal_causes = Some((facts.provider.clone(), causes));
                    }
                }
                tracing::warn!(target: "runner", session_ref, provider = %facts.provider,
                    code = %refusal.code, "compaction setup refused");
                stored.setup.ready = false;
                stored.setup.failed_at_ms = Some(now_ms);
                self.setups.lock().expect("setups").remove(session_ref);
            }
            // The provider may hold this Setup's epoch or the one before; no statement
            // goes to it until a Setup is answered.
            SetupOutcome::Unavailable(_) | SetupOutcome::Away | SetupOutcome::Gone => {
                tracing::warn!(target: "runner", session_ref, provider = %facts.provider,
                    outcome = ?outcome, "compaction setup failed");
                stored.setup.ready = false;
                // An unopened route consumed no Setup: even an exact retry at the same
                // host timestamp must try again rather than inherit an unmanaged step.
                stored.setup.failed_at_ms = (outcome != SetupOutcome::Away).then_some(now_ms);
                self.setups.lock().expect("setups").remove(session_ref);
            }
        }
        self.save(session_ref, &mut stored)?;
        let mut unknown = self.unknown_declarations.lock().unwrap();
        let pending = UnknownDeclarations {
            media: media_declared.is_none(),
            attribution: declared.is_none(),
            render_failed: render_failed_declared.is_none(),
            ..Default::default()
        };
        if outcome == SetupOutcome::Ready
            && (pending.media || pending.attribution || pending.render_failed)
        {
            unknown.insert(session_ref.to_owned(), pending);
        } else {
            unknown.remove(session_ref);
        }
        if let Some(token) = omission_setup {
            self.omitted
                .complete(session_ref, token, outcome == SetupOutcome::Ready);
        }
        Ok(outcome)
    }

    /// An unanswered catalog probe is shared by sessions of this provider. Reserve the
    /// retry before reading so concurrent triggers (or a cancelled read) cannot stampede it.
    async fn setup_declaration(
        &self,
        facts: &Facts,
        route: &dyn Route,
        capability: &'static str,
        new_setup: bool,
    ) -> Option<bool> {
        let probe = self
            .declaration_probes
            .lock()
            .unwrap()
            .entry((facts.provider.clone(), capability))
            .or_default()
            .clone();
        let mut last = probe.lock().await;
        if let Some((at, answer)) = *last {
            if answer.is_some() && !new_setup
                || answer.is_none() && at.elapsed() < std::time::Duration::from_secs(60)
            {
                return answer;
            }
        }
        *last = Some((tokio::time::Instant::now(), None));
        match route.provides(capability).await {
            Ok(answer) => {
                *last = Some((tokio::time::Instant::now(), Some(answer)));
                Some(answer)
            }
            Err(error) => {
                tracing::debug!(target: "compaction", provider = %facts.provider, capability, %error,
                    "the catalog couldn't be read; the capability is still unknown");
                None
            }
        }
    }

    async fn refresh_declarations(
        &self,
        session_ref: &str,
        facts: &Facts,
        route: &dyn Route,
        entries: &[Entry],
        now_ms: u64,
        needs_media: bool,
    ) -> Result<Option<SetupOutcome>, String> {
        use cortexkit_role_compaction as role;
        let pending = self
            .unknown_declarations
            .lock()
            .unwrap()
            .get(session_ref)
            .cloned();
        let Some(mut pending) = pending else {
            return Ok(None);
        };
        let Ok(_refreshing) = pending.refreshing.clone().try_lock_owned() else {
            return Ok(None);
        };
        let generation = {
            let _guard = self.lock(session_ref).lock_owned().await;
            if !self.load(session_ref)?.setup.ready {
                return Ok(None);
            }
            self.setup_generation(session_ref)
        };
        let read = |needed, capability| async move {
            if needed {
                self.setup_declaration(facts, route, capability, false)
                    .await
            } else {
                None
            }
        };
        let (media, attribution, render_failed) = tokio::join!(
            read(
                pending.media && needs_media,
                role::COMPACTION_MEDIA_LIMITS_PROVIDES
            ),
            read(
                pending.attribution,
                role::COMPACTION_ENTRY_SPEAKS_FOR_PROVIDES
            ),
            read(
                pending.render_failed,
                role::COMPACTION_RENDER_FAILED_PROVIDES
            ),
        );
        if media.is_none() && attribution.is_none() && render_failed.is_none() {
            return Ok(None);
        }
        let guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        if !stored.setup.ready || self.setup_generation(session_ref) != generation {
            return Ok(None);
        }
        if media == Some(true) {
            // Media limits belong in Setup as well as ride/notice conditions. A provider
            // that was set up without them needs the new Setup before those statements.
            drop(guard);
            return self
                .setup_with_media(session_ref, facts, route, entries, now_ms, true)
                .await
                .map(Some);
        }
        if media == Some(false) {
            pending.media = false;
        }
        if let Some(declared) = attribution {
            stored.setup.entry_speaks_for = declared;
            pending.attribution = false;
        }
        if let Some(declared) = render_failed {
            stored.setup.render_failed = declared;
            pending.render_failed = false;
        }
        self.save(session_ref, &mut stored)?;
        let mut unknown = self.unknown_declarations.lock().unwrap();
        if pending.media || pending.attribution || pending.render_failed {
            unknown.insert(session_ref.to_owned(), pending);
        } else {
            unknown.remove(session_ref);
        }
        Ok(None)
    }

    /// The host compaction marker for the applied view's cut. `markers` are the ids
    /// of the compaction marker messages in the host's transcript: a marker the host was
    /// asked for and that is now there is recorded written, and the next notice reports
    /// it. Returns the marker to ask the host for now: when the applied view has a cut no
    /// marker stands for yet, or when one asked for more than `MARKER_RETRY_MS` ago still
    /// isn't there. A marker still awaited takes the newest cut, since the host asks for
    /// its text only when it writes it ([`Self::marker_to_write`]). `new_id` mints the id
    /// of the host's marker message.
    ///
    /// `failed` are the ids of markers the host started and ended unwritten. A host keeps
    /// such an id, and refuses a second marker under it, so an awaited marker whose id is
    /// among them is asked for again at once under a new id.
    ///
    /// A finished marker the runner didn't ask for may already stand for the cut:
    /// `standing` finds one for a cut and checkpoint among the host's messages (a move
    /// script writes one where a moved session's view cuts, so the session's first turn
    /// loads only what follows). It is recorded written, as if the runner had asked for
    /// it, and no second marker is asked for at the same cut.
    ///
    /// No marker is asked for, or moved, to a cut before a moved session's own cut: the
    /// numbers after the move's cut continue above the provider's checkpoint, which no
    /// checkpoint at an earlier cut can lead to (rule MV7 refuses such views; one applied
    /// by an earlier build may still be in force).
    #[allow(clippy::too_many_arguments)]
    pub async fn marker_due(
        &self,
        session_ref: &str,
        markers: &[String],
        failed: &[String],
        entries: &[Entry],
        window: Option<&WindowBase>,
        now_ms: u64,
        new_id: impl FnOnce() -> String,
        standing: impl FnOnce(&str, u64) -> Option<String>,
    ) -> Result<Option<Marker>, String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        let mut marker = stored.views.marker.clone();
        if let Some(marker) = marker.as_mut() {
            if !marker.written && markers.contains(&marker.id) {
                marker.written = true;
                let version = marker.version;
                stored.outbox.event(Event::MarkerWritten { version });
            }
        }
        // A moved session's numbers after its first cut continue above the checkpoint
        // its provider gave, so a marker there records that checkpoint, not the moved
        // history's positional numbers.
        let moved = stored.views.moved.clone();
        let cut = stored.views.rendered().and_then(|view| {
            let through = cut_through(view)?;
            if moved
                .as_ref()
                .is_some_and(|moved| cut_before_move(entries, window, through, moved))
            {
                return None;
            }
            // The host holds nothing up to the border, so there is nothing to mark.
            stored
                .views
                .window_at_border(through)
                .is_none()
                .then_some(())?;
            Some((
                view.version,
                through.clone(),
                stored.views.checkpoint_through(entries, through, window)?,
            ))
        });
        let due = match cut {
            None => None,
            Some((version, through, checkpoint)) => match marker.take() {
                Some(written) if written.written && written.through == through => {
                    marker = Some(written);
                    None
                }
                Some(mut pending) if !pending.written => {
                    pending.version = version;
                    pending.through = through;
                    pending.checkpoint = checkpoint;
                    // A person's own app also compacts when it wants to, under an id of its
                    // own, and takes the same text. The asked marker isn't needed then.
                    if let Some(id) = standing(&pending.through, checkpoint) {
                        pending.id = id;
                        pending.written = true;
                        stored.outbox.event(Event::MarkerWritten { version });
                    }
                    let refused = !pending.written && failed.contains(&pending.id);
                    if refused {
                        pending.id = new_id();
                    }
                    let retry = refused
                        || !pending.written && pending.asked_at_ms + MARKER_RETRY_MS <= now_ms;
                    if retry {
                        pending.asked_at_ms = now_ms;
                    }
                    marker = Some(pending.clone());
                    retry.then_some(pending)
                }
                _ => match standing(&through, checkpoint) {
                    Some(id) => {
                        stored.outbox.event(Event::MarkerWritten { version });
                        marker = Some(Marker {
                            version,
                            through,
                            id,
                            checkpoint,
                            asked_at_ms: now_ms,
                            written: true,
                        });
                        None
                    }
                    None => {
                        let next = Marker {
                            version,
                            through,
                            id: new_id(),
                            checkpoint,
                            asked_at_ms: now_ms,
                            written: false,
                        };
                        marker = Some(next.clone());
                        Some(next)
                    }
                },
            },
        };
        if stored.views.marker != marker {
            Arc::make_mut(&mut stored.views).marker = marker;
        }
        self.save(session_ref, &mut stored)?;
        Ok(due)
    }

    /// A model request of the session was rendered at `at_ms` (the host's clock) under
    /// the view applied now, showing the model the part numbers `shown`; `estimate` is the
    /// runner's estimate of its size ([`StepPlan::estimate`]).
    pub async fn rendered(
        &self,
        session_ref: &str,
        at_ms: u64,
        shown: Option<super::views::Shown>,
        estimate: Option<u64>,
    ) -> Result<(), String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        keep_request(&mut stored, at_ms, shown, estimate);
        self.save(session_ref, &mut stored)
    }

    /// A model request of the session was rendered at `at_ms` from `entries`, its
    /// numbered entries, showing the model `shown`: [`Self::record_numbers`] and
    /// [`Self::rendered`] in one store transaction. The caller answers the request only
    /// after this returns, so the numbers it shows are stored before its reply can name
    /// one, as when they were written apart. Numbers already recorded, and a request the
    /// session's newest kept one already records, write nothing.
    pub async fn rendered_from(
        &self,
        session_ref: &str,
        at_ms: u64,
        entries: &[Entry],
        shown: super::views::Shown,
        estimate: u64,
    ) -> Result<(), String> {
        let numbers = self.unrecorded_numbers(session_ref, entries)?;
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        keep_request(&mut stored, at_ms, Some(shown), Some(estimate));
        self.store
            .save_with_numbers(session_ref, &mut stored, at_ms, &numbers)
            .map_err(|e| e.to_string())
    }

    /// The view each assistant message was produced under, by message id. `replies` are
    /// the session's assistant messages with the time the host stamped each: one not yet
    /// attributed belongs to the latest request rendered before it, and is recorded so.
    /// Replies from before any recorded request (history from before the runner, a
    /// moved session) have none.
    /// Only `replies` are read and recorded, so a session's attributions growing with
    /// every turn doesn't grow what each step loads; the answer holds only those replies.
    pub async fn generated_under(
        &self,
        session_ref: &str,
        replies: &[(String, u64)],
    ) -> Result<HashMap<String, AppliedView>, String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self
            .store
            .load_to_change(session_ref)
            .map_err(|e| e.to_string())?;
        // Attributions recorded by builds that kept them in the session's state move to
        // their own table once.
        if !stored.views.generated_under.is_empty() {
            self.recover(session_ref, &mut stored)?;
            let legacy: Vec<(String, AppliedView)> =
                std::mem::take(&mut Arc::make_mut(&mut stored.views).generated_under)
                    .into_iter()
                    .collect();
            self.store
                .put_reply_views(session_ref, &legacy)
                .map_err(|error| error.to_string())?;
            self.save(session_ref, &mut stored)?;
        }
        let mids: Vec<&str> = replies.iter().map(|(mid, _)| mid.as_str()).collect();
        let mut known = self
            .store
            .reply_views(session_ref, &mids)
            .map_err(|error| error.to_string())?;
        let mut new = Vec::new();
        for (mid, created) in replies {
            if known.contains_key(mid) {
                continue;
            }
            let view = stored
                .requests
                .iter()
                .rev()
                .find(|request| request.at_ms <= *created)
                .and_then(|request| request.view.clone());
            if let Some(view) = view {
                known.insert(mid.clone(), view.clone());
                new.push((mid.clone(), view));
            }
        }
        self.store
            .put_reply_views(session_ref, &new)
            .map_err(|error| error.to_string())?;
        Ok(known)
    }

    /// The request that wrote a reply stamped at `created` (the host's clock): when it
    /// was rendered, and the part numbers it showed the model. It's the latest request
    /// rendered before the reply. `None` when that request is no longer kept, or showed
    /// no numbers.
    pub async fn writing_request(
        &self,
        session_ref: &str,
        created: u64,
    ) -> Result<Option<(u64, super::views::Shown)>, String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let stored = self.read(session_ref)?;
        Ok(stored
            .requests
            .iter()
            .rev()
            .find(|request| request.at_ms <= created)
            .and_then(|request| Some((request.at_ms, request.shown.clone()?))))
    }

    /// Record the numbers of `entries`' parts, shown by a request rendered at `at_ms`,
    /// that no earlier step recorded: from the newest entry back to the first one already
    /// recorded. A number a revert gave to a new part gets a new record, and the record
    /// from before stays for references written before then.
    pub fn record_numbers(
        &self,
        session_ref: &str,
        at_ms: u64,
        entries: &[Entry],
    ) -> Result<(), String> {
        let new = self.unrecorded_numbers(session_ref, entries)?;
        if new.is_empty() {
            return Ok(());
        }
        self.store
            .record_numbers(session_ref, at_ms, &new)
            .map_err(|error| error.to_string())
    }

    /// The numbers [`Self::record_numbers`] records for `entries`, as `(number, message,
    /// part)`.
    fn unrecorded_numbers(
        &self,
        session_ref: &str,
        entries: &[Entry],
    ) -> Result<Vec<(u64, String, String)>, String> {
        // The newest messages whose numbers no earlier request recorded: every message
        // on a session's first request, a few on each one after.
        let mids: Vec<&str> = entries
            .iter()
            .rev()
            .map(|entry| entry.mid.as_str())
            .collect();
        let unrecorded = self
            .store
            .unrecorded_run(session_ref, &mids)
            .map_err(|error| error.to_string())?;
        let mut new = Vec::new();
        for entry in entries.iter().rev().take(unrecorded) {
            for part in &entry.parts {
                if let Some(tag) = part.tag {
                    new.push((tag, entry.mid.clone(), part.id.clone()));
                }
            }
        }
        Ok(new)
    }

    /// The message and part `number` named for a request rendered at `at_ms`.
    pub fn numbered(
        &self,
        session_ref: &str,
        number: u64,
        at_ms: u64,
    ) -> Result<Option<(String, String)>, String> {
        self.store
            .numbered(session_ref, number, at_ms)
            .map_err(|error| error.to_string())
    }

    /// Every message and part `number` was ever given, oldest first
    /// ([`super::store::CompactionStore::numbered_ever`]).
    pub fn numbered_ever(
        &self,
        session_ref: &str,
        number: u64,
    ) -> Result<Vec<(String, String)>, String> {
        self.store
            .numbered_ever(session_ref, number)
            .map_err(|error| error.to_string())
    }

    /// When a request first numbered any part of message `mid`
    /// ([`super::store::CompactionStore::first_numbered_at`]).
    pub fn first_numbered_at(&self, session_ref: &str, mid: &str) -> Result<Option<u64>, String> {
        self.store
            .first_numbered_at(session_ref, mid)
            .map_err(|error| error.to_string())
    }

    /// The marker the host was asked for and hasn't written yet.
    pub fn awaited_marker(&self, session_ref: &str) -> Result<Option<Marker>, String> {
        Ok(self
            .read(session_ref)?
            .views
            .marker
            .clone()
            .filter(|marker| !marker.written))
    }

    /// What the host's own compaction stores when it runs, asked when it does: the marker
    /// the host was asked for, while the applied view still cuts where that marker stands.
    /// A marker is asked for at the applied view's cut, but the host may run its compaction
    /// much later (OpenCode 2 waits until the session is idle); a marker whose view was
    /// dropped or replaced by one cutting elsewhere since then is [`MarkerWrite::Stale`],
    /// and its host writes none.
    pub fn marker_to_write(&self, session_ref: &str) -> Result<MarkerWrite, String> {
        let views = self.read(session_ref)?.views;
        let Some(marker) = views.marker.clone().filter(|marker| !marker.written) else {
            return Ok(MarkerWrite::None);
        };
        if views.rendered().and_then(cut_through) == Some(&marker.through) {
            Ok(MarkerWrite::Write(marker))
        } else {
            Ok(MarkerWrite::Stale(marker))
        }
    }

    /// Forget marker `id`, which the host was asked for and was then refused
    /// ([`MarkerWrite::Stale`]), unless it has been written or replaced since. The next
    /// notice then asks for a marker at the cut applied by then, under a new id.
    pub async fn forget_marker(&self, session_ref: &str, id: &str) -> Result<(), String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        if stored
            .views
            .marker
            .as_ref()
            .is_some_and(|marker| marker.id == id && !marker.written)
        {
            Arc::make_mut(&mut stored.views).marker = None;
            self.save(session_ref, &mut stored)?;
        }
        Ok(())
    }

    /// A model request of the session, rendered at `at_ms` by the host's clock, went out
    /// without asking the module, as its host's plugin reports afterwards. Memory only:
    /// the next size reading uses it to tell which kept request wrote which reply
    /// ([`measured_anchor`]).
    pub fn request_unasked(&self, session_ref: &str, at_ms: u64) {
        self.unasked.record(session_ref, at_ms);
    }

    /// Whether this process has had the session's Setup answered. A session an earlier
    /// process set up reads as not set up: its next step sends Setup again
    /// ([`Self::setups`]).
    pub fn set_up_here(&self, session_ref: &str) -> bool {
        self.setups
            .lock()
            .expect("setups")
            .contains_key(session_ref)
    }

    /// Whether the provider handed over a view that is accepted and not applied yet: it
    /// applies at the session's next step boundary.
    pub fn view_waits(&self, session_ref: &str) -> Result<bool, String> {
        Ok(self.read(session_ref)?.views.pending.is_some())
    }

    /// Whether the session's next request rides on a model provider's length refusal
    /// ([`KeptRefusal::ride_owed`]): one is kept, no view has answered it, and no request
    /// has ridden on it since the ride sent right after it brought no view.
    pub fn refusal_rides(&self, session_ref: &str) -> Result<bool, String> {
        let stored = self.read(session_ref)?;
        Ok(stored
            .setup
            .length_refusal
            .is_some_and(|kept| kept.ride_owed && !kept.answered_by(&stored.views)))
    }

    /// Keep a model provider's length refusal of one of the session's requests, which
    /// replaces any kept before (a new refusal asks again), with the provider's count
    /// when it stated one. Stored before the ride that follows is sent, so a restart
    /// meanwhile leaves the session's next request to ride on it. Answers whether the
    /// provider manages the session, so that ride can be sent now: one that doesn't yet
    /// is set up by the session's next step, which then rides.
    pub async fn keep_length_refusal(
        &self,
        session_ref: &str,
        request_tokens: Option<u64>,
    ) -> Result<bool, String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        stored.setup.length_refusal = Some(KeptRefusal {
            request_tokens,
            applied_version: stored.views.applied.as_ref().map(|view| view.version),
            ride_owed: true,
        });
        self.save(session_ref, &mut stored)?;
        Ok(stored.setup.ready)
    }

    /// Ride `over_limit` right after a model provider's length refusal ended one of the
    /// session's runs: `request_tokens` is the provider's count, absent when it stated
    /// none, never an estimate. `entries` and `window` are the session's history as
    /// [`Self::before_step`] takes them, for the ride's conditions. Nothing waits on the
    /// answer, so its deadline is [`super::rides::REFUSAL_DEADLINE_MS`]. A provider that
    /// says it holds no Setup for the session gets one at the next step. The caller hands
    /// a view in the answer over as `session.apply_view` takes one.
    pub async fn ride_after_refusal(
        &self,
        session_ref: &str,
        facts: &Facts,
        route: &dyn Route,
        entries: &[Entry],
        request_tokens: Option<u64>,
    ) -> Result<provider::RideOutcome, String> {
        Ok(self
            .limit_ride(session_ref, facts, route, entries, request_tokens, None)
            .await?
            .expect("a length refusal does not require the media declaration"))
    }

    pub(crate) async fn media_ride(
        &self,
        session_ref: &str,
        facts: &Facts,
        route: &dyn Route,
        entries: &[Entry],
        media_over: Vec<cortexkit_role_compaction::media::MediaOver>,
        deadline_ms: u64,
    ) -> Result<Option<provider::RideOutcome>, String> {
        self.limit_ride(
            session_ref,
            facts,
            route,
            entries,
            None,
            Some((media_over, deadline_ms)),
        )
        .await
    }

    pub(crate) fn may_ride_for_media(
        &self,
        session_ref: &str,
        facts: &Facts,
    ) -> Result<bool, String> {
        let setup = self.read(session_ref)?.setup;
        Ok(setup.ready
            && (facts.media_for(&setup)
                || self
                    .unknown_declarations
                    .lock()
                    .unwrap()
                    .get(session_ref)
                    .is_some_and(|pending| pending.media)))
    }

    /// Apply the view the provider handed over last, without a model request: for a chat
    /// about to leave this session, which would never send the request that applies it.
    /// One that no longer fits is dropped as at a step. Whether a view was applied.
    pub(crate) async fn apply_accepted(
        &self,
        session_ref: &str,
        facts: &Facts,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<bool, String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        let Some(version) = stored.views.pending.as_ref().map(|view| view.version) else {
            return Ok(false);
        };
        let rules = facts.rules();
        let refusal = Views::refuse_pending_before_numbers(
            &mut stored.views,
            entries,
            window,
            facts.unknown_through.as_deref(),
        )
        .or_else(|| {
            Views::at_step_boundary_shared(
                &mut stored.views,
                entries,
                window,
                &rules,
                facts.check_floor_for_view(&rules),
            )
        });
        if let Some((version, refusal)) = refusal {
            log_refused(session_ref, version, &refusal, "before a switch");
            stored.outbox.event(Event::ViewRefused { version, refusal });
        }
        Views::rebase_shared(&mut stored.views, entries, window);
        clear_answered_refusal(session_ref, &mut stored);
        let applied = stored
            .views
            .applied
            .as_ref()
            .is_some_and(|view| view.version == version);
        if applied {
            stored.promote_floor = facts.promoted_floor(&rules);
        }
        self.save(session_ref, &mut stored)?;
        Ok(applied)
    }

    /// Apply a view a held media request just received. An out-of-band provider
    /// refusal only queues its view; the next ordinary step applies it instead.
    pub(crate) async fn apply_media_ride_view(
        &self,
        session_ref: &str,
        facts: &Facts,
        version: u64,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<Option<(HostPlan, u32)>, String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        let rules = facts.rules();
        if stored
            .views
            .pending
            .as_ref()
            .is_some_and(|view| view.version == version)
        {
            let refusal = Views::refuse_pending_before_numbers(
                &mut stored.views,
                entries,
                window,
                facts.unknown_through.as_deref(),
            )
            .or_else(|| {
                Views::at_step_boundary_shared(
                    &mut stored.views,
                    entries,
                    window,
                    &rules,
                    facts.check_floor_for_view(&rules),
                )
            });
            if let Some((version, refusal)) = refusal {
                log_refused(session_ref, version, &refusal, "media ride answer");
                stored.outbox.event(Event::ViewRefused { version, refusal });
            }
            Views::rebase_shared(&mut stored.views, entries, window);
            clear_answered_refusal(session_ref, &mut stored);
            if stored
                .views
                .applied
                .as_ref()
                .is_some_and(|view| view.version == version)
            {
                stored.promote_floor = facts.promoted_floor(&rules);
            }
        }
        let plan = if stored
            .views
            .applied
            .as_ref()
            .is_some_and(|view| view.version == version)
        {
            let rendering = stored.views.rendering_rules(&facts.model.model, &rules);
            super::plan::host_plan(
                entries,
                stored.views.served().as_deref(),
                stored.views.applied_plan_version(),
                window,
                &rendering,
                facts.floor_after_promotion(stored.promote_floor.as_ref()),
            )
            .ok()
            .map(|mut plan| {
                plan.signs_above = facts.signs_above(entries);
                (plan, stored.views.applied_render_epoch())
            })
        } else {
            None
        };
        self.save(session_ref, &mut stored)?;
        if plan.is_some() {
            let after = entries
                .last()
                .map(|entry| entry.ordinal)
                .or_else(|| window.map(|base| base.ordinal))
                .unwrap_or(0);
            self.steps.record(session_ref, after, Some(version));
        }
        Ok(plan)
    }

    #[allow(clippy::too_many_arguments)]
    async fn limit_ride(
        &self,
        session_ref: &str,
        facts: &Facts,
        route: &dyn Route,
        entries: &[Entry],
        request_tokens: Option<u64>,
        media: Option<(Vec<cortexkit_role_compaction::media::MediaOver>, u64)>,
    ) -> Result<Option<provider::RideOutcome>, String> {
        if media.is_some() {
            self.refresh_declarations(session_ref, facts, route, entries, crate::now().0, true)
                .await?;
        }
        // The provider may read the session's history to answer.
        self.provider_reads(session_ref);
        // Read in one locked section with the ride's stamp, as a step's ride reads them.
        let (reading, order, applied, moved, floor_declared, generation, media_declared) = {
            let _guard = self.lock(session_ref).lock_owned().await;
            let stored = self.load(session_ref)?;
            let media_declared = facts.media_for(&stored.setup);
            if media.is_some() && (!stored.setup.ready || !media_declared) {
                return Ok(None);
            }
            let order = self.statement_order(session_ref)?;
            (
                self.steps.of(session_ref),
                order,
                stored.views.applied_name(),
                stored.views.moved.clone(),
                stored.setup.signed_floor,
                self.setup_generation(session_ref),
                media_declared,
            )
        };
        let mut conditions = facts.project_media(
            facts.conditions(entries, moved.as_ref(), &reading, floor_declared),
            media_declared,
        );
        if let Some((epoch, seq)) = order {
            conditions = conditions.with_statement_order(epoch, seq, true)?;
        }
        let mut request = if let Some((over, deadline)) = media {
            RideRequest::new(Vec::new(), deadline, conditions).with_media_over(Some(over), true)
        } else {
            RideRequest::new(
                vec![cortexkit_role_compaction::ride::RideCause::OverLimit],
                super::rides::REFUSAL_DEADLINE_MS,
                conditions,
            )
        };
        if let Some(applied) = applied {
            request = request.with_applied_view(applied);
        }
        if let Some(tokens) = request_tokens {
            request = request.with_request_tokens(tokens);
        }
        tracing::info!(target: "compaction", session = session_ref, ?request_tokens, causes = ?request.causes,
            "asked the compaction provider for a view for a request over a limit");
        let started = std::time::Instant::now();
        let outcome = provider::ride(route, &request).await;
        if outcome.absence == Some(crate::absent::Absence::Away) {
            self.away.waits(session_ref, &facts.provider);
        } else {
            self.away.answered(session_ref, &facts.provider);
        }
        tracing::info!(target: "compaction", session = session_ref,
            elapsed_ms = crate::logging::elapsed_ms(started),
            with_view = outcome.view.is_some(), setup_required = outcome.setup_required,
            "compaction ride for a request over a limit round trip");
        if outcome.setup_required {
            let _guard = self.lock(session_ref).lock_owned().await;
            let mut stored = self.load(session_ref)?;
            if self.setup_generation(session_ref) == generation {
                stored.setup.ready = false;
                self.save(session_ref, &mut stored)?;
            }
        }
        Ok(Some(outcome))
    }

    /// The ride sent right after the session's length refusal brought a view the runner
    /// kept for its next step boundary: no request has to ride on the refusal again. It
    /// stays kept until that view applies.
    pub async fn refusal_ride_brought_view(&self, session_ref: &str) -> Result<(), String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        if let Some(kept) = stored.setup.length_refusal.as_mut() {
            kept.ride_owed = false;
        }
        self.save(session_ref, &mut stored)
    }

    /// The id of the last message the applied view's cut leaves out, if it has a cut.
    pub fn applied_cut(&self, session_ref: &str) -> Result<Option<String>, String> {
        Ok(self
            .read(session_ref)?
            .views
            .applied
            .as_ref()
            .and_then(cut_through)
            .cloned())
    }

    /// Record that the session's transcript changed, before anything that can fail reads
    /// it: the notice owed is then stored, and goes with the next notice the provider
    /// receives even if this one is never sent. Answers whether the provider manages the
    /// session: `false` until a Setup is answered or a view arrives, and no notice goes
    /// before Setup, so the transcript isn't needed; `true`, and the caller sends the
    /// notice ([`Self::wrote`]).
    pub async fn owe_notice(&self, session_ref: &str) -> Result<bool, String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        stored.outbox.wrote();
        self.save(session_ref, &mut stored)?;
        let managed =
            stored.setup.ready || stored.views.applied.is_some() || stored.views.pending.is_some();
        if !managed {
            self.declined
                .lock()
                .expect("declined set")
                .insert(session_ref.to_owned());
        }
        Ok(managed)
    }

    /// Keep a transcript change for the next notice without changing any of the views.
    pub(crate) async fn owe_transcript_change(
        &self,
        session_ref: &str,
        from: u64,
    ) -> Result<(), String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        stored.outbox.changed_from(from);
        self.save(session_ref, &mut stored)
    }

    pub(crate) fn has_owed_notice(&self, session_ref: &str) -> Result<bool, String> {
        let stored = self.read(session_ref)?;
        Ok(stored.outbox.in_flight || stored.outbox.dirty)
    }

    /// Send notices for test transcripts, which the caller keeps fixed for the pass.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn wrote(
        &self,
        session_ref: &str,
        facts: &Facts,
        route: &dyn Route,
        entries: &[Entry],
        changed_from: Option<u64>,
        now_ms: u64,
    ) -> Result<(), String> {
        {
            let _guard = self.lock(session_ref).lock_owned().await;
            let mut stored = self.load(session_ref)?;
            match changed_from {
                Some(from) => stored.outbox.changed_from(from),
                None => stored.outbox.wrote(),
            }
            self.save(session_ref, &mut stored)?;
        }
        let mut set_up = false;
        loop {
            match self.send_notice(session_ref, facts, route, entries).await? {
                After::Idle => return Ok(()),
                After::SendNext => {}
                After::Setup => {
                    if set_up
                        || self
                            .setup(session_ref, facts, route, entries, now_ms)
                            .await?
                            != SetupOutcome::Ready
                    {
                        return Ok(());
                    }
                    set_up = true;
                }
            }
        }
    }

    /// Whether `provider` declares separate note counts
    /// ([`cortexkit_role_compaction::COMPACTION_NOTES_TOKENS_PROVIDES`]), as the daemon's
    /// catalog says, read at most once a minute per provider. Setup records the answer too,
    /// but a session already set up keeps its Setup until it loses its provider, and a
    /// provider starts declaring with a new build, not a new Setup. Note counts are a
    /// notice member only, never part of an entry, so the provider gets them from its
    /// next notice on.
    /// `None` when the catalog can't say now; the caller then keeps the Setup's answer.
    async fn notes_declared(&self, provider: &str, route: &dyn Route) -> Option<bool> {
        let declared = self
            .declares(
                provider,
                route,
                cortexkit_role_compaction::COMPACTION_NOTES_TOKENS_PROVIDES,
            )
            .await;
        if declared.is_none() {
            tracing::debug!(target: "compaction", provider,
                "the catalog couldn't say whether the provider takes separate note counts; the Setup's answer stands");
        }
        declared
    }

    /// Whether `provider` declares statement order, an epoch and a stamp on each
    /// statement ([`cortexkit_role_compaction::COMPACTION_STATEMENT_SEQ_PROVIDES`]), read
    /// the way [`Self::notes_declared`] reads its capability. Only Setup asks: the
    /// statements after it follow what that Setup carried, so the provider never gets a
    /// statement with an epoch after a Setup without one, or the reverse, either of which
    /// it would drop. A catalog that can't say counts as no declaration: the Setup and
    /// its statements then go without epoch and stamp, exactly as they went before these
    /// existed, and the provider takes its runner state in arrival order.
    async fn statement_seq_declared(&self, provider: &str, route: &dyn Route) -> bool {
        let declared = self
            .declares(
                provider,
                route,
                cortexkit_role_compaction::COMPACTION_STATEMENT_SEQ_PROVIDES,
            )
            .await;
        if declared.is_none() {
            tracing::debug!(target: "compaction", provider,
                "the catalog couldn't say whether the provider takes statement order; this Setup and its statements go without it");
        }
        declared.unwrap_or(false)
    }

    /// Whether `provider` lists `capability`, as the daemon's catalog says, read at most
    /// once a minute per provider and capability. `None` when the catalog can't say now.
    ///
    /// A read that failed is remembered too, for a few seconds. A model step asks this
    /// before it is answered, and each read waits out its own time limit on a daemon
    /// that isn't answering; without the pause every step of every session would wait
    /// that long again.
    async fn declares(
        &self,
        provider: &str,
        route: &dyn Route,
        capability: &'static str,
    ) -> Option<bool> {
        const READ_AGAIN_AFTER: std::time::Duration = std::time::Duration::from_secs(60);
        const READ_AGAIN_AFTER_FAILURE: std::time::Duration = std::time::Duration::from_secs(10);
        let key = (provider.to_owned(), capability);
        if let Some((read_at, declared)) = self.declared.lock().unwrap().get(&key) {
            let fresh_for = match declared {
                Some(_) => READ_AGAIN_AFTER,
                None => READ_AGAIN_AFTER_FAILURE,
            };
            if read_at.elapsed() < fresh_for {
                return *declared;
            }
        }
        match route.provides(capability).await {
            Ok(declared) => {
                self.declared
                    .lock()
                    .unwrap()
                    .insert(key, (std::time::Instant::now(), Some(declared)));
                Some(declared)
            }
            Err(error) => {
                tracing::debug!(target: "compaction", provider, capability, %error,
                    "the catalog couldn't be read");
                self.declared
                    .lock()
                    .unwrap()
                    .insert(key, (std::time::Instant::now(), None));
                None
            }
        }
    }

    /// The session's next statement stamp (`statement_seq`, compaction contract W3.5).
    /// Call it with the session's lock held, in the section that reads the state the
    /// statement reports. The session's stamps then rise in the order their state was
    /// read, so a notice built before a ride carries the lower stamp even when the
    /// provider receives it after the ride, and the provider can tell it is older.
    ///
    /// Stamps never go down, across restarts too. They are reserved in blocks: before
    /// the first stamp of a block is used, the session's reserved high-water in the store
    /// is raised past the whole block, and a restarted process starts above it, skipping
    /// what was left. The process-wide table is held only to read or update the session's
    /// range, never across that store write, so the write holds back only this session,
    /// whose lock the caller already holds.
    fn next_statement_seq(&self, session_ref: &str) -> Result<u64, String> {
        let held = self
            .statement_seqs
            .lock()
            .expect("statement stamps")
            .get(session_ref)
            .copied();
        let (next, mut through) = match held {
            Some(range) => (range.next, range.through),
            None => {
                let reserved = self
                    .store
                    .statement_seq_reserved(session_ref)
                    .map_err(|e| e.to_string())?;
                (reserved.saturating_add(1), reserved)
            }
        };
        if next > STATEMENT_SEQ_MAX {
            return Err("the session's statement stamps are used up".into());
        }
        if next > through {
            through = next
                .saturating_add(STATEMENT_SEQ_BLOCK - 1)
                .min(STATEMENT_SEQ_MAX);
            self.store
                .reserve_statement_seq(session_ref, through)
                .map_err(|e| e.to_string())?;
        }
        self.statement_seqs
            .lock()
            .expect("statement stamps")
            .insert(
                session_ref.to_owned(),
                StampRange {
                    next: next + 1,
                    through,
                },
            );
        Ok(next)
    }

    /// The statement order the session's next notice or ride carries: the epoch of its
    /// latest Setup and its next stamp. `None` when that Setup carried none, because the
    /// provider didn't declare statement order then. Call it as
    /// [`Self::next_statement_seq`] is called: with the session's lock held, in the
    /// section that reads the state the statement reports.
    fn statement_order(&self, session_ref: &str) -> Result<Option<(String, u64)>, String> {
        let epoch = self
            .setups
            .lock()
            .expect("setups")
            .get(session_ref)
            .filter(|(_, stamped)| *stamped)
            .map(|(epoch, _)| epoch.clone());
        epoch
            .map(|epoch| Ok((epoch, self.next_statement_seq(session_ref)?)))
            .transpose()
    }

    /// Captured before a ride goes out, so a refusal for an old Setup cannot clear a
    /// newer Setup's readiness even when the provider doesn't take statement order.
    fn setup_generation(&self, session_ref: &str) -> Option<String> {
        self.setups
            .lock()
            .expect("setups")
            .get(session_ref)
            .map(|(generation, _)| generation.clone())
    }

    /// Send one notice. The next action must read the transcript again: the provider
    /// can take long enough to answer for a write or rewrite to change the entries.
    pub(crate) async fn send_notice(
        &self,
        session_ref: &str,
        facts: &Facts,
        route: &dyn Route,
        entries: &[Entry],
    ) -> Result<After, String> {
        self.refresh_declarations(session_ref, facts, route, entries, crate::now().0, true)
            .await?;
        let notes_declared = self.notes_declared(&facts.provider, route).await;
        let notice = {
            let _guard = self.lock(session_ref).lock_owned().await;
            let mut stored = self.load(session_ref)?;
            if !stored.setup.ready {
                // A session the provider doesn't manage gets Setup first, which the
                // step path calls. Setup names the newest entry, and a success marks a
                // notice owed, which the session's next write sends, or the step itself
                // when a write came while Setup was answered ([`Self::take_set_up`]).
                return Ok(After::Idle);
            }
            // Taken before the outbox is changed below, so a stamp that can't be
            // reserved leaves no notice marked in flight. A pass that finds nothing to
            // send leaves a gap in the stamps, which the provider doesn't mind.
            let order = self.statement_order(session_ref)?;
            let applied = stored.views.applied_name();
            let conditions = facts.notice_conditions(
                entries,
                stored.views.moved.as_ref(),
                &self.steps.of(session_ref),
                stored.setup.signed_floor,
                notes_declared.unwrap_or(stored.setup.notes_tokens),
            );
            let conditions = facts.project_media(conditions, facts.media_for(&stored.setup));
            let counting = self.counts.counting(&facts.model);
            let speaks_for = stored.setup.entry_speaks_for;
            let was_dirty = stored.outbox.dirty;
            let entries =
                super::host_parts_as_declared(entries, self.host_parts_declared(session_ref));
            let entries =
                super::host_frames_as_declared(entries, self.host_frames_declared(session_ref));
            let entries = self.omitted.project(session_ref, &entries);
            // A provider refused a read to ask again later is owed one notice once the
            // runner can answer it, even when nothing changed ([`Self::wake`]).
            let wake = self.wakes.lock().expect("wakes").contains(session_ref);
            stored.outbox.wake = wake;
            if !stored.setup.render_failed {
                stored.outbox.withhold_render_failed();
            }
            let notice =
                stored
                    .outbox
                    .next(&entries, applied, conditions, Some(&counting), speaks_for);
            // Any notice that goes wakes the provider.
            if wake && notice.is_some() {
                self.wakes.lock().expect("wakes").remove(session_ref);
            }
            // Suppressing a redundant write also settles its stored obligation.
            if let Some(notice) = notice
                .as_ref()
                .filter(|_| facts.harness == crate::runner::host::OPENCODE2)
            {
                let observations = self.omission_observations(session_ref, &notice.entries);
                self.store
                    .save_omissions(
                        session_ref,
                        &mut stored,
                        super::store::OmissionWrite {
                            parts: &observations,
                            reseed: None,
                        },
                    )
                    .map_err(|error| error.to_string())?;
            } else if notice.is_some() || was_dirty != stored.outbox.dirty {
                self.save(session_ref, &mut stored)?;
            }
            let Some(mut notice) = notice else {
                return Ok(After::Idle);
            };
            // Put on the notice, not on the conditions the outbox keeps: the outbox
            // compares those with the ones it sent last to find a notice with nothing
            // new, and a stamp differs on every notice.
            if let Some((epoch, seq)) = order {
                notice.conditions.statement_epoch = Some(epoch);
                notice.conditions.statement_seq = Some(seq);
            }
            if stored.setup.sealed_history {
                notice.sealed_through = stored.views.sealed_through();
            }
            if let Some(through) = stored.views.waits_behind() {
                notice = notice
                    .with_host_compacted_through(through.clone(), stored.setup.host_compacted);
            }
            (notice, wake)
        };
        let (notice, woke) = notice;
        let started = std::time::Instant::now();
        let (answer, clear_absence) = provider::notice_observed(route, &notice).await;
        if clear_absence {
            self.away.answered(session_ref, &facts.provider);
        }
        // A wake the provider may not have taken is owed again.
        if woke && answer.is_none() {
            self.wakes
                .lock()
                .expect("wakes")
                .insert(session_ref.to_owned());
        }
        tracing::info!(target: "compaction", session = session_ref,
                elapsed_ms = crate::logging::elapsed_ms(started), answered = answer.is_some(),
                "compaction notice round trip");
        {
            let _guard = self.lock(session_ref).lock_owned().await;
            let mut stored = self.load(session_ref)?;
            let after = stored.outbox.answered(answer);
            if after == After::Setup {
                stored.setup.ready = false;
            }
            self.save(session_ref, &mut stored)?;
            Ok(after)
        }
    }

    /// Before a step's request: Setup if the provider doesn't manage the session yet, a
    /// ride when the request rewrites the cache anyway or wouldn't fit, then the pending
    /// view if it still fits. Returns the plan the step renders.
    ///
    /// `entries` are the session's numbered entries: its whole transcript when `window`
    /// is `None`, else the window after `window`'s cut ([`Self::window_base`]).
    pub async fn before_step(
        &self,
        session_ref: &str,
        facts: &Facts,
        route: &dyn Route,
        before: &Before<'_>,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<StepPlan, String> {
        self.before_step_sized(session_ref, facts, route, before, entries, window, None)
            .await
    }

    /// [`Self::before_step`], its estimate counting each part's size from `sizes`, the
    /// sizes kept with `entries` when they were mapped ([`mapped::PartSizes`]).
    #[allow(clippy::too_many_arguments)]
    pub async fn before_step_sized(
        &self,
        session_ref: &str,
        facts: &Facts,
        route: &dyn Route,
        before: &Before<'_>,
        entries: &[Entry],
        window: Option<&WindowBase>,
        sizes: Option<&mapped::PartSizes>,
    ) -> Result<StepPlan, String> {
        self.before_step_sized_with_notes(
            session_ref,
            facts,
            route,
            before,
            entries,
            window,
            sizes,
            &|_| super::plan::NoteSize::default(),
            false,
        )
        .await
    }

    /// [`Self::before_step_sized`], counting the notes each candidate plan renders.
    /// The callback uses a snapshot prepared before the step: no host or store work
    /// runs while the step holds its session lock.
    /// `recover_away` is enabled only for hosts whose running turns survive a module
    /// restart: an unopened provider route can then leave the request for the host to
    /// ask again, rather than ending the run before the provider is back.
    #[allow(clippy::too_many_arguments)]
    pub async fn before_step_sized_with_notes(
        &self,
        session_ref: &str,
        facts: &Facts,
        route: &dyn Route,
        before: &Before<'_>,
        entries: &[Entry],
        window: Option<&WindowBase>,
        sizes: Option<&mapped::PartSizes>,
        notes: &(dyn Fn(&HostPlan) -> super::plan::NoteSize + Sync),
        recover_away: bool,
    ) -> Result<StepPlan, String> {
        let refreshed = self
            .refresh_declarations(
                session_ref,
                facts,
                route,
                entries,
                before.now_ms,
                facts.media.is_some(),
            )
            .await?;
        let rules = facts.rules();
        // A pending view that still fits applies first: the request renders from it, so
        // whether the request fits is judged under it.
        let (
            ready,
            failed_at,
            applied,
            applied_view,
            served_view,
            fallback,
            plan_version,
            rendering_rules,
            mut promoted_floor,
            moved,
            requests,
            floor_declared,
            refused,
            start_name,
            start_served,
        ) = {
            let _guard = self.lock(session_ref).lock_owned().await;
            let _span = span("step_state");
            let mut stored = self.load(session_ref)?;
            let previous = stored.views.applied_name();
            // The view the session's previous request rendered from, kept only when this
            // step's boundary may replace it, so the step can say where its history first
            // differs from that request's ([`HistoryChange`]). Without a pending view the
            // boundary keeps it, and the served view below is the same one.
            let start_served = stored
                .views
                .pending
                .is_some()
                .then(|| stored.views.served().map(std::borrow::Cow::into_owned));
            if let Some((version, refusal)) = Views::refuse_pending_before_numbers(
                &mut stored.views,
                entries,
                window,
                facts.unknown_through.as_deref(),
            ) {
                log_refused(session_ref, version, &refusal, "step boundary");
                stored.outbox.event(Event::ViewRefused { version, refusal });
            }
            if let Some((version, refusal)) = Views::at_step_boundary_shared(
                &mut stored.views,
                entries,
                window,
                &rules,
                facts.check_floor_for_view(&rules),
            ) {
                log_refused(session_ref, version, &refusal, "step boundary");
                stored.outbox.event(Event::ViewRefused { version, refusal });
            }
            Views::rebase_shared(&mut stored.views, entries, window);
            let promoted_floor = stored
                .views
                .applied_name()
                .filter(|applied| Some(applied) != previous.as_ref())
                .and_then(|_| facts.promoted_floor(&rules));
            stored.promote_floor = promoted_floor.clone();
            clear_answered_refusal(session_ref, &mut stored);
            // A model provider's length refusal that no view has answered yet, which this
            // request rides on again when no request has since (`KeptRefusal::ride_owed`).
            let refused = stored
                .setup
                .length_refusal
                .filter(|kept| kept.ride_owed)
                .map(|kept| super::rides::Refused {
                    request_tokens: kept.request_tokens,
                });
            self.save(session_ref, &mut stored)?;
            (
                stored.setup.ready
                    && stored
                        .setup
                        .media_route
                        .as_ref()
                        .is_none_or(|route| facts.serving_route_matches(route)),
                stored.setup.failed_at_ms,
                stored.views.applied_name(),
                stored.views.applied.clone(),
                stored.views.served().map(std::borrow::Cow::into_owned),
                stored.views.fallback().cloned(),
                stored.views.applied_plan_version(),
                stored.views.rendering_rules(&facts.model.model, &rules),
                promoted_floor,
                stored.views.moved.clone(),
                stored.requests.clone(),
                stored.setup.signed_floor,
                refused,
                previous,
                start_served,
            )
        };
        // A failed Setup is called again at the next step, never twice in one.
        let setup = if refreshed.is_some() {
            refreshed
        } else if !ready && failed_at.is_none_or(|at| at < before.now_ms) {
            Some(
                self.setup(session_ref, facts, route, entries, before.now_ms)
                    .await?,
            )
        } else {
            None
        };
        let mut provider_away = setup == Some(SetupOutcome::Away);
        if setup == Some(SetupOutcome::Ready)
            && self
                .declined
                .lock()
                .expect("declined set")
                .remove(session_ref)
        {
            self.set_up
                .lock()
                .expect("set-up set")
                .insert(session_ref.to_owned());
        }
        // Whether the provider takes the signed floor in conditions, as its latest Setup
        // found: read again when this step may have just called Setup.
        let floor_declared = if ready {
            floor_declared
        } else {
            let _guard = self.lock(session_ref).lock_owned().await;
            self.load(session_ref)?.setup.signed_floor
        };
        // The request sends the history the applied view renders, not the whole
        // transcript: a long session whose view keeps a fraction of it isn't over its
        // window. `before.request_tokens` holds the rest of the request.
        let surface = before.request_tokens;
        let estimating = span("estimate");
        // The plan the request renders from, unless a ride's answer or the step boundary
        // below changes the applied view: run once here for the estimate, and taken as
        // the request's plan when the view stays. The estimate counts each kept part
        // whole, so it is the same under every plan version (`plan::rendered_tokens`).
        let floor = facts.floor_after_promotion(promoted_floor.as_ref());
        let planned = super::plan::host_plan(
            entries,
            served_view.as_ref(),
            plan_version,
            window,
            &rendering_rules,
            floor,
        );
        let estimate = surface.saturating_add(match &planned {
            Ok(plan) => super::plan::request_tokens_sized(entries, plan, sizes, notes(plan)),
            // As `rendered_tokens` estimates a view that doesn't fit: without it.
            Err(_) => {
                super::plan::host_plan(entries, None, plan_version, window, &rendering_rules, floor)
                    .map(|plan| {
                        super::plan::request_tokens_sized(entries, &plan, sizes, notes(&plan))
                    })
                    .unwrap_or(0)
            }
        });
        let mut before = before.clone();
        before.refused = refused;
        // The measured reply the size is anchored on, found once: the plan the estimate
        // was made under is what a request that didn't ask was rendered under, and a
        // ride below may replace it.
        let marks = self.unasked.of(session_ref);
        let grown = |reply: usize, from: u64, to: u64| {
            let plan = planned.as_ref().ok()?;
            let before = entries[reply].ordinal;
            Some(super::plan::entries_tokens_sized(
                entries,
                plan,
                sizes,
                &|entry| {
                    entry.ordinal < before && entry.written_at > from && entry.written_at <= to
                },
            ))
        };
        let anchor = measured_anchor(
            entries,
            &facts.fills,
            &requests,
            &Unasked {
                marks: &marks,
                view: applied.as_ref(),
                grown: &grown,
            },
        );
        before.request_tokens = measured_from(anchor, estimate);
        drop(estimating);
        let ride = super::rides::ride(&before);
        let rode: Vec<String> = ride
            .iter()
            .flat_map(|ride| ride.causes.iter().map(|cause| format!("{cause:?}")))
            .collect();
        let ridden = match &ride {
            Some(ride) => {
                let _span = span("ride");
                // The provider may read the session's history to answer.
                self.provider_reads(session_ref);
                // Which plan the estimate came from: the window's, the whole transcript's,
                // or the whole transcript's again after the window's plan failed; and the
                // view it was made under (none when the applied view didn't plan).
                let pass = match (before.replanned, window.is_some()) {
                    (true, _) => "whole transcript, after the window's plan failed",
                    (false, true) => "window",
                    (false, false) => "whole transcript",
                };
                let estimate_view = planned
                    .as_ref()
                    .ok()
                    .and(served_view.as_ref())
                    .map(|view| view.version);
                tracing::info!(target: "compaction", session = session_ref, causes = ?ride.causes,
                    request_tokens = before.request_tokens, usable_tokens = before.usable_tokens,
                    pass, estimate_view = ?estimate_view,
                    "asked the compaction provider for a view before a step");
                // What the ride states about the runner that can move while this step
                // waits (the applied view, and the size reading of the newest request) is
                // read here, in one locked section, with the ride's stamp. A notice built
                // at any other moment then has either a lower stamp and the same or older
                // state, or a higher stamp and the same or newer state, and the provider
                // can order the two by stamp alone. A stamp taken earlier in the step
                // would let a notice built in between carry a higher stamp with an older
                // reading than this ride's. Taken after a Setup this step made, it is
                // above that Setup's stamp and beside that Setup's epoch.
                let (reading, ride_order, ride_applied, generation, media_declared) = {
                    let _guard = self.lock(session_ref).lock_owned().await;
                    let stored = self.load(session_ref)?;
                    let ride_applied = stored.views.applied_name();
                    let ride_order = self.statement_order(session_ref)?;
                    (
                        self.steps.of(session_ref),
                        ride_order,
                        ride_applied,
                        self.setup_generation(session_ref),
                        facts.media_for(&stored.setup),
                    )
                };
                let mut conditions = facts.project_media(
                    facts.conditions(entries, moved.as_ref(), &reading, floor_declared),
                    media_declared,
                );
                if let Some((epoch, seq)) = ride_order {
                    conditions = conditions.with_statement_order(epoch, seq, true)?;
                }
                let mut request =
                    RideRequest::new(ride.causes.clone(), ride.deadline_ms, conditions);
                if let Some(applied) = ride_applied {
                    request = request.with_applied_view(applied);
                }
                if let Some(tokens) = ride.request_tokens {
                    request = request.with_request_tokens(tokens);
                }
                let started = std::time::Instant::now();
                let outcome = provider::ride(route, &request).await;
                provider_away = outcome.absence == Some(crate::absent::Absence::Away);
                if provider_away {
                    self.away.waits(session_ref, &facts.provider);
                } else {
                    self.away.answered(session_ref, &facts.provider);
                }
                tracing::info!(target: "compaction", session = session_ref,
                    elapsed_ms = crate::logging::elapsed_ms(started),
                    with_view = outcome.view.is_some(), "compaction ride round trip");
                Some((outcome, generation))
            }
            None => None,
        };
        let _guard = self.lock(session_ref).lock_owned().await;
        let state = span("step_state");
        let mut stored = self.load(session_ref)?;
        // This request rode on the kept length refusal: no later request rides on it
        // again, whatever the ride brought (one retry; a provider that answered `nothing`
        // twice has judged the request, and its next length refusal is the next signal).
        // A ride that never went out leaves it owed.
        if refused.is_some()
            && ridden
                .as_ref()
                .is_some_and(|(outcome, _)| outcome.dispatched)
        {
            if let Some(kept) = stored.setup.length_refusal.as_mut() {
                kept.ride_owed = false;
            }
        }
        if let Some((outcome, generation)) = ridden {
            if outcome.setup_required && self.setup_generation(session_ref) == generation {
                stored.setup.ready = false;
            }
            if let Some(view) = outcome.view {
                let version = view.version;
                // The ride went to the session's provider, the one module the runner asks
                // for its views, so that module handed this view over.
                let by = Some(facts.provider.as_str());
                let before_numbers = super::views::cut_before_numbers(
                    &view,
                    entries,
                    window,
                    facts.unknown_through.as_deref(),
                );
                let checked = match before_numbers {
                    Some(refusal) => Err(Fit::Refused(refusal)),
                    None => Views::accept_shared(
                        &mut stored.views,
                        by,
                        view.clone(),
                        entries,
                        window,
                        &rules,
                        facts.check_floor_for_view(&rules),
                    ),
                };
                let refused = match checked {
                    Ok(()) => None,
                    Err(Fit::Refused(refusal)) => Some(refusal),
                    // It names a message before the window: checked over the whole
                    // transcript at the next step, which reads it for this pending view.
                    Err(Fit::Outside(_)) => {
                        Views::accept_unchecked_shared(&mut stored.views, by, view).err()
                    }
                };
                if let Some(refusal) = refused {
                    log_refused(session_ref, version, &refusal, "ride answer");
                    stored.outbox.event(Event::ViewRefused { version, refusal });
                }
            }
        }
        if let Some((version, refusal)) = Views::refuse_pending_before_numbers(
            &mut stored.views,
            entries,
            window,
            facts.unknown_through.as_deref(),
        ) {
            log_refused(session_ref, version, &refusal, "step boundary");
            stored.outbox.event(Event::ViewRefused { version, refusal });
        }
        if let Some((version, refusal)) = Views::at_step_boundary_shared(
            &mut stored.views,
            entries,
            window,
            &rules,
            facts.check_floor_for_view(&rules),
        ) {
            log_refused(session_ref, version, &refusal, "step boundary");
            stored.outbox.event(Event::ViewRefused { version, refusal });
        }
        Views::rebase_shared(&mut stored.views, entries, window);
        clear_answered_refusal(session_ref, &mut stored);
        if promoted_floor.is_none() {
            stored.promote_floor = stored
                .views
                .applied_name()
                .filter(|view| Some(view) != applied.as_ref())
                .and_then(|_| facts.promoted_floor(&rules));
            promoted_floor = stored.promote_floor.clone();
        }
        // A window holds only what follows the applied view's cut. Without an applied
        // view whose cut it holds (a pending first view that didn't apply, a cut before
        // the window), it isn't the history the step renders.
        if window.is_some() && stored.views.base.is_none() {
            self.save(session_ref, &mut stored)?;
            return Err(STALE_WINDOW.into());
        }
        drop(state);
        let planning = span("plan");
        let version = stored.views.applied_plan_version();
        let floor = facts.floor_after_promotion(promoted_floor.as_ref());
        let rendering_rules = stored.views.rendering_rules(&facts.model.model, &rules);
        // The view, its fallback and plan version the estimate planned under are still
        // the ones the request renders from, so the plan is the one the estimate ran. A
        // host's report that it couldn't render the view can move the fallback while the
        // session's lock was released for the ride.
        let unchanged = self.reuses_plans()
            && stored.views.applied_name() == applied
            && stored.views.fallback() == fallback.as_ref()
            && version == plan_version;
        let planned = match planned {
            planned if unchanged => planned,
            _ => super::plan::host_plan(
                entries,
                stored.views.served().as_deref(),
                version,
                window,
                &rendering_rules,
                floor,
            ),
        };
        let plan = match planned {
            Ok(plan) => plan,
            Err(refusal) => {
                // The applied view no longer fits (a revert removed what it names): the
                // step renders without it, and the provider is told.
                if stored.views.applied.is_some() || stored.views.applied_by.is_some() {
                    let applied = Arc::make_mut(&mut stored.views).take_applied();
                    if let Some(applied) = applied {
                        self.count_dropped_applied_view();
                        log_refused(session_ref, applied.version, &refusal, "applied view");
                        stored.outbox.event(Event::ViewRefused {
                            version: applied.version,
                            refusal,
                        });
                    }
                }
                if stored.promote_floor.take().is_some() {
                    promoted_floor = None;
                }
                // Without the view, the whole transcript renders, not just the window.
                if window.is_some() {
                    self.save(session_ref, &mut stored)?;
                    return Err(STALE_WINDOW.into());
                }
                super::plan::host_plan(
                    entries,
                    None,
                    stored.views.applied_plan_version(),
                    window,
                    &rules,
                    facts.floor_after_promotion(promoted_floor.as_ref()),
                )
                .map_err(|refusal| format!("transcript doesn't plan: {refusal:?}"))?
            }
        };
        // A moved session numbers its new messages from above its provider's checkpoint,
        // so over its whole transcript the plan's highest number is that, until a newer
        // message is numbered. A window already counts from its base's checkpoint.
        let mut plan = plan;
        plan.signs_above = facts.signs_above(entries);
        if let (Some(moved), None) = (&stored.views.moved, window) {
            plan.last_tag = last_number_after(entries, moved);
        } else if let Some(floor) = stored.views.import_tag_floor {
            plan.last_tag = plan.last_tag.max(floor);
        }
        drop(planning);
        // Where the request's history first differs from the previous request's: only
        // where a new view applied at this step, by its boundary or a ride's answer. A
        // step whose view stays renders the same history and appends to it.
        let history = (stored.views.applied_name() != start_name).then(|| {
            let _span = span("history_change");
            let old = start_served.clone().unwrap_or_else(|| served_view.clone());
            history_change(
                entries,
                old.as_ref(),
                stored.views.served().as_deref(),
                &plan,
                version,
                window,
                &rendering_rules,
                facts.floor_after_promotion(promoted_floor.as_ref()),
            )
        });
        let view_version = stored.views.applied.as_ref().map(|view| view.version);
        let managed = stored.setup.ready || view_version.is_some();
        // The estimate kept with the request is of the view it renders, which a ride's
        // answer may have just replaced.
        let estimate = if stored.views.applied.as_ref().map(|view| view.version)
            == applied_view.as_ref().map(|view| view.version)
            && stored.views.fallback() == fallback.as_ref()
            && version == plan_version
        {
            estimate
        } else {
            let _span = span("estimate");
            surface.saturating_add(super::plan::request_tokens_sized(
                entries,
                &plan,
                sizes,
                notes(&plan),
            ))
        };
        // A request that would send history a cut already left behind, with no view to
        // render it, never goes out. Its size never withholds it: the runner's estimate
        // decides nothing (compaction contract RD4), and only the model provider's own
        // length refusal says a request didn't fit.
        let withheld = withheld(&stored.views);
        let saving = span("step_state");
        self.save(session_ref, &mut stored)?;
        drop(saving);
        if recover_away
            && provider_away
            && (withheld.is_some() || !managed)
            && self.away.waits(session_ref, &facts.provider)
        {
            return Err(PROVIDER_AWAY.into());
        }
        if let Some(reason) = withheld {
            tracing::warn!(target: "compaction", session = session_ref, reason,
                "refused a step before it reached the model; its run ends compaction_unavailable");
            return Err(format!("{WITHHELD}: {reason}"));
        }
        // Only a managed session's request goes out. Its reply is stored after the newest
        // message stored now, and the prompt size it reports names the view it renders
        // with.
        if managed {
            let after = entries
                .last()
                .map(|entry| entry.ordinal)
                .or_else(|| window.map(|base| base.ordinal))
                .unwrap_or(0);
            self.steps.record(session_ref, after, view_version);
        }
        Ok(StepPlan {
            plan,
            cut: stored.views.applied.as_ref().and_then(cut_through).cloned(),
            view_version,
            render_epoch: stored.views.applied_render_epoch(),
            managed,
            estimate,
            request_tokens: before.request_tokens,
            usable_tokens: before.usable_tokens,
            rode,
            history,
        })
    }

    /// The part numbers the session's next model request shows, by message id and part
    /// id: the plan of the view that request renders from (a pending view that still
    /// fits, else the applied one) over `entries`, the session's numbered entries on its
    /// active path. Nothing stored changes.
    pub async fn next_shown(
        &self,
        session_ref: &str,
        facts: &Facts,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<BTreeMap<(String, String), u64>, String> {
        let plan = self.next_plan(session_ref, facts, entries, window).await?;
        let shown = plan.shown(entries);
        Ok(entries
            .iter()
            .flat_map(|entry| {
                entry.parts.iter().filter_map(|part| {
                    let tag = part.tag.filter(|tag| shown.contains(*tag))?;
                    Some(((entry.mid.clone(), part.id.clone()), tag))
                })
            })
            .collect())
    }

    /// The plan the session's next model request renders from, unless a ride before it
    /// answers a new view: the view that request renders (a pending view that still fits,
    /// else the applied one) over `entries`, the session's numbered entries on its active
    /// path. Nothing stored changes.
    pub async fn next_plan(
        &self,
        session_ref: &str,
        facts: &Facts,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<super::plan::HostPlan, String> {
        self.next_render(session_ref, facts, entries, window)
            .await
            .map(|next| next.plan)
    }

    /// [`Self::next_plan`], with the version of the view it renders and, when that is a view
    /// no request rendered yet, where the history changes.
    pub async fn next_render(
        &self,
        session_ref: &str,
        facts: &Facts,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<NextRender, String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut views = self.read(session_ref)?.views;
        let rules = facts.rules();
        let before = views.clone();
        Views::refuse_pending_before_numbers(
            &mut views,
            entries,
            window,
            facts.unknown_through.as_deref(),
        );
        Views::at_step_boundary_shared(
            &mut views,
            entries,
            window,
            &rules,
            facts.check_floor_for_view(&rules),
        );
        let new_view = views.applied_name() != before.applied_name();
        let promoted_floor = views
            .applied_name()
            .filter(|_| new_view)
            .and_then(|_| facts.promoted_floor(&rules));
        let floor = facts.floor_after_promotion(promoted_floor.as_ref());
        let version = views.applied_plan_version();
        let rendering_rules = views.rendering_rules(&facts.model.model, &rules);
        let mut plan = super::plan::host_plan(
            entries,
            views.served().as_deref(),
            version,
            window,
            &rendering_rules,
            floor,
        )
        .or_else(|_| super::plan::host_plan(entries, None, PLAN_VERSION, window, &rules, floor))
        .map_err(|refusal| format!("transcript doesn't plan: {refusal:?}"))?;
        plan.signs_above = facts.signs_above(entries);
        if let (Some(moved), None) = (&views.moved, window) {
            plan.last_tag = last_number_after(entries, moved);
        } else if let Some(floor) = views.import_tag_floor {
            plan.last_tag = plan.last_tag.max(floor);
        }
        let history = new_view.then(|| {
            history_change(
                entries,
                before.served().as_deref(),
                views.served().as_deref(),
                &plan,
                version,
                window,
                &rendering_rules,
                floor,
            )
        });
        Ok(NextRender {
            plan,
            view_version: views.applied.as_ref().map(|view| view.version),
            history,
        })
    }

    /// The plan the session's last model request was rendered from: the applied view over
    /// `entries`, with that view's version and the render epoch it is served under.
    /// Unlike [`Self::next_plan`] a view that waits for the next step boundary is left
    /// out, since no request has been rendered under it yet. Nothing stored changes.
    ///
    /// A fork of a session whose host kept none of its requests is based on this plan
    /// (`runner::fork`): the plan must be the one the session's last request went out
    /// under, or the fork's request would not start with that request's bytes.
    pub async fn applied_plan(
        &self,
        session_ref: &str,
        facts: &Facts,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<(super::plan::HostPlan, Option<u64>, u32), String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let views = self.read(session_ref)?.views;
        let rules = views.rendering_rules(&facts.model.model, &facts.rules());
        let mut plan = super::plan::host_plan(
            entries,
            views.served().as_deref(),
            views.applied_plan_version(),
            window,
            &rules,
            facts.floor(),
        )
        .map_err(|refusal| format!("transcript doesn't plan: {refusal:?}"))?;
        plan.signs_above = facts.signs_above(entries);
        if let (Some(moved), None) = (&views.moved, window) {
            plan.last_tag = last_number_after(entries, moved);
        } else if let Some(floor) = views.import_tag_floor {
            plan.last_tag = plan.last_tag.max(floor);
        }
        Ok((
            plan,
            views.applied.as_ref().map(|view| view.version),
            views.applied_render_epoch(),
        ))
    }

    /// How the session's parts are numbered when it moved here from another host.
    pub fn moved(&self, session_ref: &str) -> Result<Option<Moved>, String> {
        Ok(self.read(session_ref)?.views.moved.clone())
    }

    /// The compact form `session.entries` serves an entry in, for what the session's provider
    /// declared at its last Setup, without the token counts, which only a page can carry.
    pub fn compact_form(
        &self,
        session_ref: &str,
    ) -> Result<impl Fn(&Entry) -> Entry + Send + Sync + 'static, String> {
        let speaks_for = self.read(session_ref)?.setup.entry_speaks_for;
        let host_parts = self.host_parts_declared(session_ref);
        Ok(move |entry: &Entry| compact_entry(entry, speaks_for, host_parts))
    }

    /// Where the session's window starts: a step reads only the entries after it.
    /// `None` reads the whole transcript.
    pub fn window_base(&self, session_ref: &str) -> Result<Option<WindowBase>, String> {
        Ok(self.read(session_ref)?.views.base.clone())
    }

    /// The window base, candidate cut and applied view's name, from one read of the
    /// session's state.
    pub fn window_state(&self, session_ref: &str) -> Result<WindowState, String> {
        let views = self.read(session_ref)?.views;
        Ok(WindowState {
            cut: views
                .rendered()
                .and_then(super::views::cut_through)
                .or_else(|| views.pending.as_ref().and_then(super::views::cut_through))
                .cloned(),
            view: views.applied_name(),
            base: views.base.clone(),
        })
    }

    /// The session's views as stored now, only to be read.
    pub fn views(&self, session_ref: &str) -> Result<Arc<Views>, String> {
        Ok(self.read(session_ref)?.views)
    }

    /// Why the session's next step must not reach the model whatever it reads
    /// ([`withheld`]): no view is applied or waiting over history a move or a written
    /// marker already cut. `None` when a step may go out, or must still read to find
    /// out. `set_up` asks this only of a session its provider manages now: a step
    /// of one that isn't reads its window first, so that its Setup names it.
    pub fn withheld_now(
        &self,
        session_ref: &str,
        set_up: bool,
    ) -> Result<Option<&'static str>, String> {
        let stored = self.read(session_ref)?;
        // As [`Self::load`] counts it: a Setup an earlier process had answered doesn't.
        let ready = stored.setup.ready
            && self
                .setups
                .lock()
                .expect("setups")
                .contains_key(session_ref);
        if (set_up && !ready) || stored.views.pending.is_some() {
            return Ok(None);
        }
        Ok(withheld(&stored.views))
    }

    /// Stop rendering with views that no longer fit the session's history, and tell the
    /// provider why in its next notice (`view_refused`), as a step does when a view
    /// stops fitting ([`Self::before_step`]). Each view is named by its version, so one
    /// replaced meanwhile stays. Dropping the applied view drops its window too; reads
    /// then start after `drop.anchor`. `drop.changed_from` reports the entries from that
    /// ordinal on as changed (`transcript_changed`).
    pub async fn drop_views(&self, session_ref: &str, drop: Dropped) -> Result<(), String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        if let Some(from) = drop.changed_from {
            stored.outbox.changed_from(from);
        }
        let mut refused = Vec::new();
        let views = Arc::make_mut(&mut stored.views);
        if let Some((version, refusal)) = drop.applied {
            if views
                .applied
                .as_ref()
                .is_some_and(|view| view.version == version)
            {
                views.take_applied();
                views.base = None;
                self.count_dropped_applied_view();
                log_refused(session_ref, version, &refusal, "applied view");
                refused.push(Event::ViewRefused { version, refusal });
            }
        }
        if let Some((version, refusal)) = drop.pending {
            if views
                .pending
                .as_ref()
                .is_some_and(|view| view.version == version)
            {
                views.pending = None;
                views.pending_by = None;
                log_refused(session_ref, version, &refusal, "pending view");
                refused.push(Event::ViewRefused { version, refusal });
            }
        }
        if drop.unanchor || drop.anchor.is_some() {
            views.anchor = drop.anchor;
        }
        for event in refused {
            stored.outbox.event(event);
        }
        self.save(session_ref, &mut stored)
    }

    /// The host's requests start with a compaction of its own from now on, or don't any more
    /// ([`super::views::Views::note_host_compaction`]). The provider is owed a notice, which
    /// the caller sends: it hands over a view that reaches behind the compaction.
    pub(crate) async fn host_compacted(
        &self,
        session_ref: &str,
        now: Option<super::views::HostCompacted>,
        reached: &[String],
    ) -> Result<(), String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        let refused = Arc::make_mut(&mut stored.views).note_host_compaction(now, reached);
        for (version, refusal) in refused {
            log_refused(
                session_ref,
                version,
                &refusal,
                "the host compacted by itself",
            );
            stored.outbox.event(Event::ViewRefused { version, refusal });
        }
        self.wake(session_ref);
        self.save(session_ref, &mut stored)
    }

    /// The views when the host's next request goes out as the host builds it, because the
    /// person left compaction to the host or no view reaches behind the host's own compaction
    /// yet. `None` when the request has to be planned, which also calls Setup.
    pub(crate) async fn hosts_own_request(
        &self,
        session_ref: &str,
    ) -> Result<Option<Arc<Views>>, String> {
        if !self.set_up_here(session_ref) {
            return Ok(None);
        }
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        let views = &stored.views;
        if !stored.setup.ready || (views.left_to_host.is_none() && views.waits_behind().is_none()) {
            return Ok(None);
        }
        if views.pending.is_some() {
            if views.left_to_host != Some(true) {
                return Ok(None);
            }
            Arc::make_mut(&mut stored.views).in_front();
            self.save(session_ref, &mut stored)?;
        }
        Ok(Some(stored.views.clone()))
    }

    /// A host couldn't render applied view `version` of the session where `at` says
    /// (compaction contract W6.6a): move the view's rendering fallback one way
    /// ([`Views::render_failed`]), which every later plan of that version renders by.
    /// `entries` are the session's numbered entries, read as `window` says, against which
    /// a skip is checked. The fallback and the report the provider is owed for it
    /// (`view_refused` with `render_failed`, only to a provider that declared
    /// `compaction-render-failed/v1` at its latest Setup) are stored in one write, so a
    /// restart neither loses the fallback nor sends the report twice. Answers whether the
    /// fallback moved: a host then renders the step again.
    pub async fn render_failed(
        &self,
        session_ref: &str,
        facts: &Facts,
        version: u64,
        at: &FailedAt,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<bool, String> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref)?;
        let mut views = (*stored.views).clone();
        let rules = views.rendering_rules(&facts.model.model, &facts.rules());
        let Some(moved) = views.render_failed(
            version,
            at,
            entries,
            window,
            &rules,
            crate::runner::signed_floor::check_floor(facts.floor()),
        ) else {
            tracing::warn!(target: "compaction", session = session_ref, version,
                mid = ?at.mid, part = ?at.part, field = ?at.field,
                applied = ?stored.views.applied.as_ref().map(|view| view.version),
                fallback = ?stored.views.fallback(),
                "a host couldn't render a compaction view, and its rendering fallback has nowhere further to go; the step is refused");
            return Ok(false);
        };
        stored.views = Arc::new(views);
        match &moved.fallback {
            RenderFallback::Skip { mid, part, .. } => {
                tracing::warn!(target: "compaction", session = session_ref, version, %mid, %part,
                    field = ?at.field,
                    "a host couldn't render a compaction view's edit: the view renders without every replace of that part from now on, which rewrites the prompt cache from that part on once");
            }
            RenderFallback::NoView { .. } => {
                tracing::warn!(target: "compaction", session = session_ref, version,
                    mid = ?at.mid, part = ?at.part, field = ?at.field,
                    "a host couldn't render a compaction view: requests render with no view until the provider's next view applies");
            }
        }
        if stored.setup.render_failed {
            stored.outbox.event(Event::ViewRefused {
                version,
                refusal: moved.report,
            });
        }
        self.save(session_ref, &mut stored)?;
        Ok(true)
    }

    /// The lowest and highest part numbers earlier requests showed for message `mid`.
    pub fn shown_numbers(
        &self,
        session_ref: &str,
        mid: &str,
    ) -> Result<Option<(u64, u64)>, String> {
        self.store
            .number_range(session_ref, mid)
            .map_err(|error| error.to_string())
    }

    /// The highest part number any request of the session recorded showing, including on
    /// messages an undo has since removed; `None` before the first numbered request.
    pub fn highest_shown_number(&self, session_ref: &str) -> Result<Option<u64>, String> {
        self.store
            .highest_number(session_ref)
            .map_err(|error| error.to_string())
    }

    /// Whether the session's applied or pending view needs entries outside the window.
    pub fn reaches_outside(
        &self,
        session_ref: &str,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<bool, String> {
        Ok(window.is_some()
            && self
                .read(session_ref)?
                .views
                .reaches_outside(entries, window))
    }

    /// Install the first view of a session moved here from another host, with the
    /// numbering `checkpoint` its provider gave ([`super::views::Views::install_moved`]).
    /// `entries` are the session's entries as the runner numbers them before the install,
    /// read as `window` says.
    pub async fn install_moved(
        &self,
        session_ref: &str,
        facts: &Facts,
        view: cortexkit_role_compaction::view::View,
        checkpoint: u64,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<(), InstallRefusal> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref).map_err(InstallRefusal::Store)?;
        Arc::make_mut(&mut stored.views).install_moved(
            view,
            checkpoint,
            entries,
            window,
            &facts.rules(),
            facts.check_floor_for_view(&facts.rules()),
        )?;
        stored.promote_floor = facts.promoted_floor(&facts.rules());
        self.save(session_ref, &mut stored)
            .map_err(InstallRefusal::Store)
    }

    /// Install the first view of a session moved here after a border
    /// ([`super::views::Views::install_after_border`]).
    pub async fn install_after_border(
        &self,
        session_ref: &str,
        facts: &Facts,
        view: cortexkit_role_compaction::view::View,
        entries: &[Entry],
    ) -> Result<(), InstallRefusal> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self.load(session_ref).map_err(InstallRefusal::Store)?;
        Arc::make_mut(&mut stored.views).install_after_border(
            view,
            entries,
            &facts.rules(),
            facts.check_floor_for_view(&facts.rules()),
        )?;
        stored.promote_floor = facts.promoted_floor(&facts.rules());
        self.save(session_ref, &mut stored)
            .map_err(InstallRefusal::Store)
    }

    /// Serve the provider's call on the session's `compaction-runner/v1` route.
    /// `entries` are the session's numbered entries on the active path: its whole
    /// transcript when `window` is `None`, else the window after `window`'s cut. A call
    /// the window can't answer gives `Ok(None)`, and the caller serves it again with the
    /// whole transcript. `caller` is the module the daemon attested for the route, which
    /// the caller has checked is the session's provider; a view it hands over is recorded
    /// as applied by it.
    #[allow(clippy::too_many_arguments)]
    pub async fn serve(
        &self,
        session_ref: &str,
        facts: &Facts,
        caller: &str,
        method: &str,
        request: Value,
        entries: &[Entry],
        window: Option<&WindowBase>,
    ) -> Result<Option<Value>, Refusal> {
        let _guard = self.lock(session_ref).lock_owned().await;
        let mut stored = self
            .load(session_ref)
            .map_err(|e| Refusal::new("internal", e, None))?;
        let Some(served) = self.with_read_entries(session_ref, entries, |entries| {
            super::serve::serve(
                caller,
                method,
                request,
                entries,
                window,
                &facts.rules(),
                facts.check_floor_for_view(&facts.rules()),
                facts.unknown_through.as_deref(),
                &mut stored,
                Some(&self.counts.counting(&facts.model)),
            )
        })?
        else {
            return Ok(None);
        };
        if let Some(refused) = &served.refused_view {
            tracing::warn!(target: "compaction", session = session_ref, version = refused.version,
                refusal = ?refused.refusal, built_through = refused.built_through,
                new_signed = refused.new_signed, when = "apply_view",
                "refused a compaction view the provider handed over; its answer says why");
        }
        if served.changed {
            // An accepted view is saved before the answer goes out, so a restart can't
            // lose a view the provider was told was accepted.
            self.save(session_ref, &mut stored)
                .map_err(|e| Refusal::new("internal", e, None))?;
        }
        if facts.harness == crate::runner::host::OPENCODE2
            && method == cortexkit_role_compaction::ops::SESSION_ENTRIES
            && self.omitted.declared(session_ref).is_some()
        {
            let page = serde_json::from_value::<cortexkit_role_compaction::read::ReadPage>(
                served.answer.clone(),
            )
            .map_err(|e| Refusal::new("internal", e.to_string(), None))?;
            self.observe_omission_parts(session_ref, &page.entries)
                .map_err(|e| Refusal::new("internal", e, None))?;
        }
        Ok(Some(served.answer))
    }

    fn with_read_entries<T>(
        &self,
        session_ref: &str,
        entries: &[Entry],
        project: impl FnOnce(&[Entry]) -> T,
    ) -> T {
        let entries = super::host_parts_as_declared(entries, self.host_parts_declared(session_ref));
        let entries =
            super::host_frames_as_declared(entries, self.host_frames_declared(session_ref));
        let entries = self.omitted.project(session_ref, &entries);
        project(&entries)
    }

    /// Full `session.entries` projection of an already checked, indexed message. The
    /// same declaration gates and token counts apply without loading the other messages
    /// in the model's current request.
    pub(crate) fn full_read_entry(
        &self,
        session_ref: &str,
        entry: &Entry,
        model: Option<&ModelRef>,
        speaks_for: bool,
    ) -> Entry {
        let counting = model.map(|model| self.counts.counting(model));
        self.with_read_entries(session_ref, std::slice::from_ref(entry), |entries| {
            super::read::form(
                &entries[0],
                &cortexkit_role_compaction::read::Detail::Full,
                counting.as_ref(),
                speaks_for,
            )
        })
    }

    /// Whether the session's provider reads whom an entry speaks for. It takes the session's
    /// record, so whoever reads many entries asks once.
    pub(crate) fn reads_speaks_for(&self, session_ref: &str) -> Result<bool, String> {
        Ok(self.load(session_ref)?.setup.entry_speaks_for)
    }
}

/// What [`Compaction::drop_views`] drops, and where reads start after it.
#[derive(Clone, Debug, Default)]
pub struct Dropped {
    /// The applied view's version and why it no longer fits.
    pub applied: Option<(u64, cortexkit_role_compaction::view::ViewRefusal)>,
    /// The pending view's version and why it no longer fits.
    pub pending: Option<(u64, cortexkit_role_compaction::view::ViewRefusal)>,
    /// The message reads start after from now on ([`super::views::Views::anchor`]).
    pub anchor: Option<String>,
    /// Clear the anchor even when `anchor` names none: the change reached the session's
    /// first message, so reads start at its start.
    pub unanchor: bool,
    /// The ordinal from which the entries differ from what the provider was told.
    pub changed_from: Option<u64>,
}

/// What a step reads the session's window by ([`Compaction::window_state`]).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WindowState {
    /// Where the window starts ([`Compaction::window_base`]).
    pub base: Option<WindowBase>,
    /// The rendered view's cut, or the pending view's cut if it applies at the next
    /// step boundary ([`STALE_WINDOW`]).
    pub cut: Option<String>,
    /// The applied view's name.
    pub view: Option<AppliedView>,
}

/// Keep a model request of the session rendered at `at_ms` under the view applied now,
/// among its latest [`RENDERED_KEPT`]; one the newest kept request already records (a
/// host asking for the same request again) is not kept twice.
fn keep_request(
    stored: &mut Stored,
    at_ms: u64,
    shown: Option<super::views::Shown>,
    estimate: Option<u64>,
) {
    let request = Rendered {
        at_ms,
        view: stored.views.applied_name(),
        shown,
        estimate,
    };
    let requests = &mut stored.requests;
    if requests.last() == Some(&request) {
        return;
    }
    requests.push(request);
    if requests.len() > RENDERED_KEPT {
        requests.drain(..requests.len() - RENDERED_KEPT);
    }
}

/// What [`Compaction::before_step`] answers when the window its `entries` were read as
/// no longer starts at the applied view's cut: a pending first view didn't apply, or the
/// applied view stopped fitting. The caller reads the window that is true now and calls
/// again.
pub const STALE_WINDOW: &str = "the window no longer starts at the applied view's cut";

/// The start of what [`Compaction::before_step`] answers when the step must not reach the
/// model at all ([`withheld`]): the caller ends the step's run `compaction_unavailable`,
/// as for a session its provider doesn't manage.
pub const WITHHELD: &str = "the step's request was withheld from the model";

/// A step needed a provider that never received its call. Surviving hosts ask again
/// without acknowledging the request or recording a step refusal.
pub(crate) const PROVIDER_AWAY: &str = "compaction provider is recovering";

/// Whether `error`, what [`Compaction::before_step`] answered, withheld the step's
/// request from the model ([`WITHHELD`]).
pub fn is_withheld(error: &str) -> bool {
    error.starts_with(WITHHELD)
}

/// Why a step whose views are `views` must not send its request, or `None` when it may.
///
/// A session whose history a cut has already left behind has no view-less request to
/// send: a moved session's history is the old host's whole session, often millions of
/// tokens, and a host that wrote its compaction marker loads only the messages after it,
/// so a plan over the whole transcript names messages the host's request doesn't hold.
/// When such a session's applied view is dropped, or none is applied, or its host couldn't
/// render it and it renders no view ([`super::views::RenderFallback::NoView`]), its steps
/// are refused until the provider's next view applies.
fn withheld(views: &super::views::Views) -> Option<&'static str> {
    if views.left_to_host.is_some() {
        return Some("the person left the session's compaction to the host");
    }
    if views.waits_behind().is_some() {
        return Some(
            "the host compacted the session by itself, and no view reaches behind that yet",
        );
    }
    if views.rendered().is_none() {
        if views.moved.is_some() || views.border.is_some() {
            return Some(
                "the session moved here from another host, and no compaction view of its history is applied",
            );
        }
        if views.marker.as_ref().is_some_and(|marker| marker.written) {
            return Some(
                "the host's compaction marker cut the session's history, and no compaction view is applied",
            );
        }
    }
    None
}

/// Clear the session's kept length refusal once a view newer than the one applied when
/// it was kept has applied: that view is the provider's answer to it.
fn clear_answered_refusal(session_ref: &str, stored: &mut super::store::Loaded) {
    if stored
        .setup
        .length_refusal
        .is_some_and(|kept| kept.answered_by(&stored.views))
    {
        stored.setup.length_refusal = None;
        tracing::info!(target: "compaction", session = session_ref,
            version = stored.views.applied.as_ref().map(|view| view.version),
            "a view applied after a model provider's length refusal; the refusal is no longer kept");
    }
}

/// Log a view the runner refused after the provider handed it over, with the refusal
/// the next notice carries (`view_refused`). A refused view throws away the provider's
/// work on it, so the reason has to be readable on the runner's side too. `when` names
/// where the refusal came from: a view the provider answered when the runner asked for
/// one before a step (a ride), a pending view checked at a step boundary, or the applied
/// view no longer fitting the transcript.
fn log_refused(
    session_ref: &str,
    version: u64,
    refusal: &cortexkit_role_compaction::view::ViewRefusal,
    when: &'static str,
) {
    tracing::warn!(target: "compaction", session = session_ref, version, ?refusal, when,
        "refused a compaction view; the provider's next notice says why");
}

/// What a size reading knows of the session's requests that went out without asking the
/// module, which keep no estimate of their own.
pub(super) struct Unasked<'a> {
    /// When each was rendered, by the host's clock, oldest first.
    pub marks: &'a [u64],
    /// The view the step's estimate was planned under. `grown` holds only for a kept
    /// request that names the same one.
    pub view: Option<&'a AppliedView>,
    /// The estimate, under that plan, of the entries before entry `reply` that were
    /// written after `from` and no later than `to`. `None` when the estimate had no plan.
    pub grown: &'a dyn Fn(usize, u64, u64) -> Option<u64>,
}

impl Unasked<'static> {
    /// No request went out without asking: every reply's request kept its own estimate.
    #[cfg(any(test, feature = "test-seams"))]
    pub(super) fn none() -> Self {
        fn nothing(_: usize, _: u64, _: u64) -> Option<u64> {
            None
        }
        Unasked {
            marks: &[],
            view: None,
            grown: &nothing,
        }
    }
}

/// The reply a size reading is anchored on: the prompt size the provider measured for
/// the newest reply in `entries` that has one in `fills` ([`StepFills::reading`]), with
/// the runner's own estimate of the request that wrote that reply. `None` when no reply
/// offers both.
///
/// A request that asked the module keeps its estimate in `requests`. One that did not
/// keeps nothing, so the latest kept request at or before its reply is an earlier one,
/// and the newest mark between the two says so. Its estimate is then that earlier
/// request's plus what was written between the two renders, which is everything it
/// appended: both went out under the same plan, system text and notes, since those change
/// only where a request asks. That holds while the step's estimate is planned under the
/// view the kept request names; under another view the reading goes on to an older
/// reply, as it does past a reply with nothing measured.
fn measured_anchor(
    entries: &[Entry],
    fills: &StepFills,
    requests: &[Rendered],
    unasked: &Unasked<'_>,
) -> Option<(u64, u64)> {
    entries.iter().enumerate().rev().find_map(|(index, entry)| {
        let prompt = fills.reading(entry)?;
        let kept = requests
            .iter()
            .rev()
            .find(|request| request.at_ms <= entry.written_at)?;
        let then = kept.estimate?;
        let rendered = unasked
            .marks
            .iter()
            .rev()
            .find(|at| **at > kept.at_ms && **at <= entry.written_at);
        match rendered {
            None => Some((prompt, then)),
            Some(at) if kept.view.as_ref() == unasked.view => {
                let grown = (unasked.grown)(index, kept.at_ms, *at)?;
                Some((prompt, then.saturating_add(grown)))
            }
            Some(_) => None,
        }
    })
}

/// The size of the request a step is about to send, in tokens, anchored on what the
/// provider measured ([`measured_anchor`]). `estimate` is the runner's own estimate of it
/// (bytes over four, which can be far off for a given model's tokenizer and for what its
/// host leaves out of a request). With an anchor, the answer is the measured size plus
/// how much the runner's estimate grew since the anchor's request: the error common to
/// both estimates cancels, and parts a view dropped since count as shrinking. Otherwise
/// the estimate itself.
fn measured_from(anchor: Option<(u64, u64)>, estimate: u64) -> u64 {
    match anchor {
        Some((prompt, then)) if estimate >= then => prompt.saturating_add(estimate - then),
        Some((prompt, then)) => prompt.saturating_sub(then - estimate),
        None => estimate,
    }
}

/// [`measured_from`] the anchor [`measured_anchor`] finds.
#[cfg(any(test, feature = "test-seams"))]
fn measured_estimate(
    entries: &[Entry],
    fills: &StepFills,
    requests: &[Rendered],
    estimate: u64,
    unasked: &Unasked<'_>,
) -> u64 {
    measured_from(measured_anchor(entries, fills, requests, unasked), estimate)
}

/// The highest number of a moved session's parts after its first cut, or the
/// provider's checkpoint when none is numbered yet.
fn last_number_after(entries: &[Entry], moved: &Moved) -> u64 {
    let after = entries
        .iter()
        .position(|entry| entry.mid == moved.through)
        .map_or(0, |at| at + 1);
    entries[after..]
        .iter()
        .flat_map(|entry| entry.parts.iter().filter_map(|part| part.tag))
        .max()
        .unwrap_or(moved.checkpoint)
        .max(moved.checkpoint)
}

#[cfg(test)]
mod render_failed_tests;
#[cfg(test)]
mod statement_seq_tests;
#[cfg(test)]
mod tests;
