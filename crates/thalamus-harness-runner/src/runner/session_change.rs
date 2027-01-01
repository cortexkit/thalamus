//! The owner's mid-session plan changes (llm-runner §10.2, `session_change`):
//! `session.refresh`, `session.refresh_policy` and `session.flush_prefix`.
//!
//! A refresh normally fetches the new plan's items as admission does. An effort-only
//! refresh can reuse the last accepted surface. Sender and reader grants, model
//! selection and cache policy can change on acceptance; the model-facing text and tool
//! definitions wait for the selected policy to allow the change, ordinarily at a run
//! boundary. A declaring host can use an eligible change at a riding point in a run.
//!
//! A host may install tools in place, either before the next prompt or on the run's
//! first request. The runner commits the offered plan after the host confirms it.
//! For a host that cannot install in place, the idle-boundary path can restart the host
//! on the pending tools while keeping its native session. An install failure leaves
//! the plan pending and records the failure.

use super::{
    billing, errors, host, plan, record_patch::RecordPatch, session_lock::SessionGuard, Binding,
    Refusal, RunRecord, Runner, SendRecord, SessionRecord,
};
use crate::native_tools::{Registration, Selection};
use crate::runner::Shared;
use cortexkit_role_llm_runner::{
    baseline::{applied_by, Baseline, EffectiveBaseline, PendingChange, Rungs},
    delivery_order::PlanSender,
    rungs,
    session_change::{
        check_refetch, refresh_order_with_refetch, AlreadyAppliedDetail, FlushPrefixReply,
        FlushPrefixRequest, GenerationStaleDetail, PendingSupersededDetail, RefreshOrder,
        RefreshPolicyReply, RefreshPolicyRequest, RefreshReply, RelaunchRefreshRequest,
    },
};
use cortexkit_role_tool_provider::catalog::composition_digest;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

/// How many accepted refreshes, policy changes and flushes are remembered, so a repeat
/// of a recent one gets the same answer. Owners repeat a request after a lost reply,
/// within seconds; an older repeat is answered as a new request would be.
const REMEMBERED: usize = 16;

/// The words of the refusal that tells an owner to say what changed. An owner may ask without a
/// note to find out whether one is needed, and then asks again with it.
pub(super) const NOTE_WANTED: &str =
    "system_note is required: the system text changed since the last accepted plan";

pub(super) const MID_RUN_APPLY: &str = "mid_run_apply";
pub(super) const ON_NEXT_VIEW: &str = cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW;
#[cfg(any(test, feature = "test-seams"))]
const BEFORE_MID_RUN_WRITE: &str = "before_mid_run_write";
#[cfg(any(test, feature = "test-seams"))]
const AFTER_MID_RUN_WRITE: &str = "after_mid_run_write";

/// A point where a later request can apply a pending change.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Riding {
    /// The host checked the history change with the riding test for its route.
    History,
    /// The host has proof the provider's cache expired, not just a cache miss.
    CacheExpired,
    /// The version the host is about to render, even if it keeps cached history.
    View(u64),
}

impl Riding {
    fn reason(self) -> &'static str {
        use super::plan_notes::reasons;
        match self {
            Self::History => reasons::MID_RUN_HISTORY,
            Self::CacheExpired => reasons::MID_RUN_CACHE_EXPIRED,
            Self::View(_) => reasons::MID_RUN_NEXT_VIEW,
        }
    }
}

/// The durable generation and surface the host should use for this step.
#[derive(Debug, PartialEq)]
pub struct MidRunApplied {
    pub generation: u64,
    /// Same shape as the surface in effect, with no install offer.
    pub surface: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MidRunRecord {
    pub generation: u64,
    pub run_id: String,
    pub step: String,
    reason: String,
    /// Names removed during this run and not since restored. Only the run that saw the
    /// old surface needs the specific removal message at the tool gate.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed: Vec<String>,
    /// The removed catalog items, so a later apply in this run can check whether the
    /// same item still lets the model call the tool from a program.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    former_items: std::collections::BTreeMap<String, (String, Option<String>)>,
}

/// A session advertises this at admission only when both the runner and its host can
/// serve it. `role.describe` already points readers at the admission baseline.
pub(super) fn declare_mid_run_apply(
    baseline: &mut Baseline,
    harness: &str,
    host: &dyn host::Host,
    launch: &host::Launch,
) {
    if super::declares_group(
        harness,
        cortexkit_role_llm_runner::capabilities::SESSION_CHANGE,
    ) && host.mid_run_apply(launch)
    {
        baseline
            .session_capabilities
            .insert(MID_RUN_APPLY.into(), Value::Bool(true));
    }
}

/// The rungs this runner supports, for tools and system text alike. Every deferred rung
/// uses the reconcile rules in [`super::plan_notes`] for changes to model-facing text
/// and tools.
pub(super) fn supported_rungs(harness: &str) -> Rungs {
    let mut all = standard_rungs();
    if serves_next_view(harness) {
        add_next_view(&mut all);
    }
    Rungs {
        tools: all.clone(),
        system_text: all,
    }
}

/// The rungs a session lists before its first recorded render: the role's list without
/// `on_next_view`, which a session gains once a rendered view is recorded to compare
/// against ([`session_rungs`]).
fn standard_rungs() -> Vec<String> {
    rungs::ALL
        .iter()
        .filter(|rung| **rung != ON_NEXT_VIEW)
        .map(|rung| (*rung).to_owned())
        .collect()
}

fn serves_next_view(harness: &str) -> bool {
    matches!(
        harness,
        host::OPENCODE2 | host::PI | host::CLAUDE_CODE | host::ANTIGRAVITY
    )
}

fn add_next_view(rungs: &mut Vec<String>) {
    let immediately = rungs.len() - 1;
    rungs.insert(immediately, ON_NEXT_VIEW.into());
}

pub(super) fn session_rungs(session: &SessionRecord) -> Rungs {
    let standard = standard_rungs();
    let mut rungs = session.baseline.rungs.clone().unwrap_or_else(|| Rungs {
        tools: standard.clone(),
        system_text: standard.clone(),
    });
    // Older builds did not record the rendered view. Wait for a known baseline
    // before inviting a change to compare against it on an existing session.
    for surface in [&mut rungs.tools, &mut rungs.system_text] {
        // Older builds recorded only this rung for an Antigravity session.
        if session.harness == host::ANTIGRAVITY && *surface == [rungs::IMMEDIATELY] {
            surface.clone_from(&standard);
        }
        if !serves_next_view(&session.harness) {
            surface.retain(|rung| rung != ON_NEXT_VIEW);
        } else if session.change.rendered_view_version().is_some() && *surface == standard {
            add_next_view(surface);
        }
    }
    rungs
}

fn check_rung(session: &SessionRecord, policy: &str, surfaces: &[&str]) -> Result<(), Refusal> {
    if policy == ON_NEXT_VIEW {
        let rungs = session_rungs(session);
        for &surface in surfaces {
            let listed = if surface == cortexkit_role_llm_runner::session_change::surfaces::TOOLS {
                &rungs.tools
            } else {
                &rungs.system_text
            };
            if !serves_next_view(&session.harness) || !listed.iter().any(|rung| rung == policy) {
                return Err(Refusal::new(
                    "rung_unsupported",
                    "the session does not support this plan change rung on the surface",
                    Some(json!({"surface": surface, "rung": policy})),
                ));
            }
        }
    }
    Ok(())
}

/// A session's mid-session change state. Empty, and absent from the stored record, on a
/// session that never received a change, so a build without this group reads it as
/// before.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ChangeState {
    /// The last accepted plan's identity without its effort. Unlike fetched bytes,
    /// this distinguishes selecting an effort from asking for fresh text or tools.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_without_effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<PendingPlan>,
    /// The last mid-run apply, independent of later run-boundary changes. Stored inline
    /// so the tool gate can read its run and removed names without hydrating the record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mid_run: Option<Box<MidRunRecord>>,
    /// Recent accepted refreshes, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refreshes: Vec<AcceptedRefresh>,
    /// Recent `session.refresh_policy` requests and their answers, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub policy_sends: Vec<PolicySend>,
    /// Recent `session.flush_prefix` requests and their answers, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub flush_sends: Vec<FlushSend>,
    /// A flush is waiting for the next run boundary.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub flush_requested: bool,
    /// An applied change replaced the surface and no `surface_change` ride has reached
    /// the module since. The plugin is told, so a restarted host, which never saw the
    /// old surface, still rides before its first request. Never set by a failed
    /// restart: the provider then still sees the old tools, and a ride would make the
    /// compaction provider fold for a rebuild that doesn't happen.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ride_due: bool,
    /// The plan in effect's `Admitted::tools_digest`: what the host registered. Absent
    /// for a session admitted before it was kept, whose changes compare catalog digests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools_digest: Option<String>,
    /// The host stopped a run before a model request because the run couldn't use the
    /// plan's surface: a required change's in-place install failed at the run's start,
    /// or the surface changed after the run started (`Host::reinstalls_in_place`). That
    /// run ends `error` with `host_relaunch_failed` and this reason: the run
    /// [`Self::relaunch_abort_run`] names, or else the next run to end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relaunch_abort: Option<String>,
    /// The run [`Self::relaunch_abort`] stops, when the runner could name it: the run
    /// starting when a required change's install failed. Pi can start that run while the
    /// runner still holds the previous one active, waiting for its reply to land, so the
    /// next run to end may be that previous one. Absent, the next run to end takes the
    /// abort.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relaunch_abort_run: Option<String>,
    /// When the oldest change still pending was accepted. A refresh replacing a pending
    /// one keeps it. No rule reads it now: it says how long a change has waited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_since_ms: Option<u64>,
    /// A run's start found the pending change's reconcile point reached, and why: it is
    /// applied at that run's start, and stays due until it applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconcile: Option<super::plan_notes::Reconcile>,
    /// The session's latest model request, as far as the reconcile point looks at it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_request: Option<super::plan_notes::RequestMark>,
    /// The plan notes delivered for the pending change, oldest first. Every model request
    /// lists the ones still placed, byte for byte, until the change applies.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<super::plan_notes::PlanNote>,
    /// The deltas represented by the delivered note chain, independently of which
    /// generation is pending now. Absent before any note is delivered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub noted: Option<super::plan_notes::NotedSurface>,
    /// The hooks of earlier plan generations that live runs started with
    /// (`step_transform::in_force`). Empty unless a plan was accepted during a run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub run_hooks: Vec<super::step_transform::in_force::HookGeneration>,
    /// Indices of lost notes already covered by a later delivery.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replayed_notes: Vec<usize>,
}

impl ChangeState {
    pub(super) fn rendered_view_version(&self) -> Option<u64> {
        self.last_request.as_ref()?.view_version
    }

    pub(crate) fn is_empty(&self) -> bool {
        self == &Self::default()
    }

    pub(super) fn applies_without_reconcile(&self, pending: &PendingPlan) -> bool {
        self.notes.is_empty() && pending.surfaces().is_empty()
    }
}

/// The accepted change waiting for its rung's point, with everything its fetch
/// answered, so applying it fetches nothing.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PendingPlan {
    pub generation: u64,
    pub policy: String,
    pub plan_identity: String,
    /// The lineage the change was accepted on. Kept for the record, and for a build from
    /// before the reconcile point, which reads it: when the change applies no longer
    /// depends on it ([`ready`]).
    pub accepted_lineage: String,
    /// The last rendered view when this change began waiting for the next view.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_view_version: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system: Option<Shared<String>>,
    pub selections: Shared<Vec<Selection>>,
    /// Tool names per provider, in model-facing order, as the fetch answered them.
    pub tools: Vec<(String, Vec<String>)>,
    pub baseline: Baseline,
    #[serde(default)]
    pub senders: Shared<Vec<PlanSender>>,
    /// The new plan's readers (llm-runner `app_readers`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readers: Option<Vec<String>>,
    /// The new plan's end-of-turn word (llm-runner `turn_end_word`). It waits with the
    /// rest of the change: `session.plan_view` serves it only once the change applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_end_word: Option<String>,
    /// The display method waits for the entire plan to apply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_method: Option<super::reply_method::ReplyMethod>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_check: Option<cortexkit_role_llm_runner::answer_check::AnswerCheck>,
    /// The new plan's step-transform items.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub step_items: Vec<super::step_transform::StepItem>,
    /// The new plan's user grants.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        with = "super::step_transform::stored_grants"
    )]
    pub user_grants: Vec<cortexkit_role_step_transform_provider::grant::UserGrant>,
    /// Whether applying it changes the tool surface or its registrations.
    pub tools_changed: bool,
    /// The new plan's `Admitted::tools_digest`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<ApplyFailure>,
    /// A required change: if its restart fails, a run ends `error` with
    /// `host_relaunch_failed` instead of running on the old definitions.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub required: bool,
    /// The rich UI stamp the new plan's answers agree on when the change applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rich_ui: Option<cortexkit_role_llm_runner::rich_ui::RichUiStamp>,
    /// Per-item text provenance for stamp-only updates before the change applies.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rich_ui_answers: Vec<super::rich_ui::Answer>,
    /// The new plan's composition, which the compaction item carries to every later
    /// Setup. Only the item's provider, preset, params and tag rendering are fixed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_composition: Option<Map<String, Value>>,
    /// The compaction item the change adds to a session that has none. It takes effect
    /// with the rest of the change, and the session's next model step calls Setup to
    /// that provider for the history it already has (compaction contract S1). Absent
    /// when the session keeps the item it has, or has none and gains none. Boxed, as the
    /// session's record holds a pending change inline and is held in many deep futures.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction_added: Option<Box<crate::neutral::session::Item>>,
    /// The new plan's tool definitions, kept only for a host that installs them itself
    /// (`Host::reinstalls_in_place`): it is handed them at its next run's start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_definitions: Option<Shared<Value>>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub routes: crate::native_tools::tool_routes::OfferedRoutes,
    /// The owner's short description of the system-text change (`notes_until_rebuild`):
    /// what a plan note tells the model until the new system text applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_note: Option<String>,
    /// Whether the new plan's system text differs from the one in effect.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub system_changed: bool,
    /// The tools in effect that the new plan no longer offers. Under
    /// `notes_until_rebuild` the per-call gate refuses them from acceptance on, while
    /// requests keep offering the old list until the change applies.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed: Vec<String>,
    /// Removal instructions that differ from the plain sentence for the catalog name.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub(super) removal_texts: std::collections::BTreeMap<String, String>,
}

impl PendingPlan {
    pub(crate) fn removal_text(&self, name: &str) -> String {
        self.removal_texts
            .get(name)
            .cloned()
            .unwrap_or_else(|| cortexkit_role_llm_runner::plan_notes::tool_removal(name))
    }

    pub(super) fn reaches_view_point(&self, version: Option<u64>) -> bool {
        self.policy == ON_NEXT_VIEW && version > self.accepted_view_version
    }

    /// Only tools and system text protect a model-request prefix. Other plan metadata
    /// can advance without rebuilding that prefix.
    pub(super) fn surfaces(&self) -> Vec<&'static str> {
        // The existing tool flag is conservative: selection parameters and catalog
        // metadata can set it even with identical model-facing definitions. Such a
        // change stays pending until the plan policy allows it to apply.
        changed_surfaces(self.tools_changed, self.system_changed)
    }
}

fn removal_text(
    name: &str,
    offered_name: &str,
    codemode: Option<&str>,
    former_item: Option<(&str, &Option<String>)>,
    selections: &[Selection],
    arrived: bool,
) -> String {
    use cortexkit_role_llm_runner::plan_notes::{
        program_only, tool_moved_to_programs, tool_removal,
    };
    if let Some(codemode) = codemode.filter(|_| {
        arrived
            && former_item.is_some_and(|(provider, preset)| {
                selections.iter().any(|item| {
                    item.module_id == provider
                        && &item.preset == preset
                        && item
                            .params
                            .as_ref()
                            .is_some_and(|params| program_only(params, name))
                })
            })
    }) {
        tool_moved_to_programs(offered_name, name, codemode)
    } else {
        tool_removal(offered_name)
    }
}

pub(super) fn changed_surfaces(tools: bool, system_text: bool) -> Vec<&'static str> {
    use cortexkit_role_llm_runner::session_change::surfaces;
    [
        (tools, surfaces::TOOLS),
        (system_text, surfaces::SYSTEM_TEXT),
    ]
    .into_iter()
    .filter_map(|(changed, surface)| changed.then_some(surface))
    .collect()
}

/// Where a session's record keeps the tool definitions its host installs itself.
pub const HOST_TOOLS: &str = "host_tools";

/// The tool definitions in `definitions` whose names `answer["tools"]` doesn't list, or
/// `None` when there are none.
fn tools_not_listed(definitions: &Value, answer: &Value) -> Option<Value> {
    let listed: std::collections::BTreeSet<&str> = answer["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    let added: Vec<Value> = definitions
        .as_array()
        .into_iter()
        .flatten()
        .filter(|tool| {
            tool["name"]
                .as_str()
                .is_some_and(|name| !listed.contains(name))
        })
        .cloned()
        .collect();
    (!added.is_empty()).then_some(Value::Array(added))
}

/// The definitions `tools` as a host gets them once a plan with the step-transform `items` is in
/// effect. A host that registers a tool ahead compares it with the one its request then names.
fn as_served(tools: Value, items: &[super::step_transform::StepItem]) -> Value {
    let mut surface = json!({ "tools": tools });
    super::pre_tool::note_waits(items, &mut surface);
    super::model_names::ModelNames::render_surface(&mut surface);
    super::pre_tool::serve_waits(&mut surface);
    surface["tools"].take()
}

#[test]
fn a_tool_registered_ahead_has_the_reply_limit_its_surface_will_name() {
    let tools = json!([{"name": "notes", "reply": {"max_ms": 5_000}}]);
    let hook = json!({"provider": "rules", "params": {}, "subscriptions": [{"hook": "pre_tool",
        "phase": "validate", "ops": [], "on_unavailable": "refuse", "budget_ms": 2_000}]});
    let items = [serde_json::from_value(hook).unwrap()];
    assert_eq!(as_served(tools.clone(), &[]), tools);
    assert_eq!(as_served(tools, &items)[0]["reply"]["max_ms"], 7_000);
}

#[test]
fn only_tools_the_answer_does_not_list_are_registered_ahead() {
    let answer = json!({"tools": [{"name": "board", "description": "old"}]});
    let pending = json!([{"name": "board", "description": "new"}, {"name": "notes"}]);
    assert_eq!(
        tools_not_listed(&pending, &answer),
        Some(json!([{"name": "notes"}]))
    );
    assert_eq!(tools_not_listed(&json!([{"name": "board"}]), &answer), None);
}

/// The surface `pending` offers a host that installs it itself: the session's surface
/// with the change's system text and tools, marked `install` and with its `required`
/// marker.
fn install_offer(session: &SessionRecord, pending: &PendingPlan) -> Value {
    let mut offer = session.clone();
    offer.baseline.applied_generation = pending.generation;
    offer.launch.bootstrap.make_mut().system = pending.system.as_deref().cloned();
    if let Some(definitions) = &pending.tool_definitions {
        offer
            .frozen
            .make_mut()
            .insert(HOST_TOOLS.into(), (**definitions).clone());
    }
    let mut value = surface(&offer);
    value["install"] = json!(true);
    value["required"] = json!(pending.required);
    value
}

/// The tools and system text a host that installs them itself uses, with the plan
/// generation they belong to.
///
/// A session admitted with `tools: []` (runner contract `no_tools`) is offered no tools at
/// all, its plan's included.
pub(crate) fn surface(session: &SessionRecord) -> Value {
    let tools = if session.launch.no_tools {
        json!([])
    } else {
        session.frozen.get(HOST_TOOLS).cloned().unwrap_or(json!([]))
    };
    let mut surface = json!({
        "generation": session.baseline.applied_generation,
        "system_text": session.launch.bootstrap.system,
        "tools": tools,
    });
    session.note_hook_waits(&mut surface);
    super::model_names::ModelNames::render_surface(&mut surface);
    surface
}

/// What a plan change does to the session's compaction item, measured against the plan
/// in effect (compaction contract W2.5, llm-runner §10.2).
#[derive(Debug, PartialEq)]
enum CompactionChange {
    /// The provider, preset and params stay as they are. The composition may change: it
    /// lists every provider's tools, which a change may replace.
    Kept,
    /// A session without a compaction item gains one. Accepted: once the change applies
    /// at a run's start, the session is compacted by that provider from its next step on,
    /// which calls Setup for the history it already has.
    Added,
    /// The item is removed, or its provider, preset or params change. Refused: the
    /// provider's state for the session belongs to that item.
    Refused,
}

fn compaction_change(
    new: Option<&crate::neutral::session::Item>,
    current: Option<&crate::neutral::session::Item>,
) -> CompactionChange {
    match (new, current) {
        (None, None) => CompactionChange::Kept,
        (Some(_), None) => CompactionChange::Added,
        (Some(new), Some(current)) if !new.fixed_members_differ(current) => CompactionChange::Kept,
        _ => CompactionChange::Refused,
    }
}

/// The refusal for a change that removes the session's compaction item or changes its
/// provider, preset or params: compaction contract W2.5 names this exact detail.
fn compaction_refusal() -> Refusal {
    Refusal::new(
        errors::INVALID_PARAMS,
        "a change may add a compaction item to a session without one, but not remove or change the session's item",
        Some(json!({"field": "plan.compaction_item"})),
    )
}

/// A failed restart attempt for the pending change. The runner relaunches the host on the
/// plan in effect, or parks the session if that fails too.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ApplyFailure {
    pub reason: String,
    pub attempts: u64,
    pub last_attempt_ms: u64,
    /// The tools in effect that the pending plan no longer offers: refused at the
    /// module's per-call check until the change applies.
    #[serde(default)]
    pub withheld: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AcceptedRefresh {
    pub generation: u64,
    pub plan_identity: String,
    pub policy: String,
    pub answer: Value,
    /// Its `required` marker; absent and false are the same.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub required: bool,
    /// Its `system_note`: an identical repeat carries the same one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refetch: Option<Vec<String>>,
    #[serde(
        default,
        skip_serializing_if = "super::model_change::RefreshChoice::is_empty"
    )]
    pub(super) model_choice: super::model_change::RefreshChoice,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PolicySend {
    pub request: RefreshPolicyRequest,
    pub answer: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct FlushSend {
    pub send_id: String,
    pub answer: Value,
}

fn remember<T>(list: &mut Vec<T>, item: T) {
    list.push(item);
    if list.len() > REMEMBERED {
        list.remove(0);
    }
}

/// Where `request` stands against the changes `session` accepted: `None` for a new
/// change, the earlier answer for an identical repeat of an accepted one, or
/// `generation_stale` for a generation at or below the accepted one.
fn standing(
    session: &SessionRecord,
    request: &RelaunchRefreshRequest,
    identity: &str,
    model_choice: &super::model_change::RefreshChoice,
) -> Result<Option<Value>, Refusal> {
    let earlier = session
        .change
        .refreshes
        .iter()
        .find(|refresh| refresh.generation == request.generation);
    let accepted = session.baseline.accepted_generation;
    match refresh_order_with_refetch(
        accepted,
        request.generation,
        (identity, &request.policy, request.refetch.as_deref()),
        earlier.map(|e| {
            (
                e.plan_identity.as_str(),
                e.policy.as_str(),
                e.refetch.as_deref(),
            )
        }),
    ) {
        // An identical repeat also has the same `required` marker and `system_note`. The
        // marker decides what a failed restart does to sends, and the note what the model
        // is told, so a repeat that changes either would reuse an accepted generation for
        // different behaviour: that is stale.
        RefreshOrder::Repeat
            if earlier.is_some_and(|earlier| {
                earlier.required == request.required()
                    && earlier.system_note == request.system_note
                    && (model_choice.is_empty() || &earlier.model_choice == model_choice)
            }) =>
        {
            Ok(Some(
                earlier.expect("a repeat has its refresh").answer.clone(),
            ))
        }
        RefreshOrder::Repeat | RefreshOrder::Stale => Err(Refusal::new(
            errors::GENERATION_STALE,
            "the generation is at or below one already accepted",
            Some(json!(GenerationStaleDetail::new(accepted))),
        )),
        RefreshOrder::New => Ok(None),
    }
}

fn decode<T: serde::de::DeserializeOwned>(params: &Value) -> Result<T, Refusal> {
    serde_json::from_value(params.clone()).map_err(|error| {
        let text = error.to_string();
        if text.starts_with("invalid refetch:") {
            return Refusal::invalid("refetch");
        }
        if text.starts_with("invalid model_from:") {
            return Refusal::invalid("model_from");
        }
        if text.starts_with("invalid model_basis:") || text.starts_with("model_basis ") {
            return Refusal::invalid("model_basis");
        }
        let field = text
            .split('`')
            .nth(1)
            .filter(|_| text.starts_with("unknown field") || text.starts_with("missing field"))
            .unwrap_or("params");
        Refusal::invalid(field)
    })
}

/// The reason a required pending change's host restart failed, while that change is ready
/// at this boundary: a send's run then ends `error` with `host_relaunch_failed` instead of
/// running on the old definitions (`refresh_relaunch`).
pub(super) fn required_relaunch_failure(session: &SessionRecord) -> Option<String> {
    let pending = session.change.pending.as_ref()?;
    let failure = pending.failure.as_ref()?;
    (pending.required && ready(session, pending)).then(|| failure.reason.clone())
}

/// Whether the full plan can apply at the next run boundary. An unchanged surface can
/// apply without a reconcile point only if it leaves the rendered notes alone.
pub(super) fn ready(session: &SessionRecord, pending: &PendingPlan) -> bool {
    session.change.applies_without_reconcile(pending)
        || session.change.flush_requested
        || pending.policy == rungs::IMMEDIATELY
        || session.change.reconcile.is_some()
        || pending.reaches_view_point(session.change.rendered_view_version())
}

/// The change that takes effect with the run starting now without touching the model's
/// input ([`Runner::apply_no_surface_at_start`]). It is applied after the start is recorded,
/// and a short run can be over by then, so what a run's start records of its plan comes from
/// here.
pub(super) fn starts_with_the_run(session: &SessionRecord) -> Option<&PendingPlan> {
    session
        .change
        .pending
        .as_ref()
        .filter(|pending| pending.surfaces().is_empty() && ready(session, pending))
}

pub(super) fn due_in_place(session: &SessionRecord) -> Option<&PendingPlan> {
    session
        .change
        .pending
        .as_ref()
        .filter(|pending| !pending.surfaces().is_empty() && ready(session, pending))
}

/// The surfaces a fetched plan changes against the plan in effect.
fn changes(session: &SessionRecord, admitted: &plan::Admitted) -> (bool, bool) {
    let tool_digests = |baseline: &Baseline| -> Vec<(String, String)> {
        baseline
            .items
            .iter()
            .filter(|item| item.item.as_deref() == Some("tools"))
            .map(|item| (item.provider.clone(), item.item_digest.clone()))
            .collect()
    };
    // A provider's catalog digest can change without changing the registered tools.
    // Older records may lack the definition digest but still keep the definitions
    // handed to the host. Compare catalog digests only when neither is available.
    let tools_digest = session.change.tools_digest.clone().or_else(|| {
        session
            .frozen
            .get(HOST_TOOLS)
            .filter(|tools| tools.is_array())
            .and_then(|tools| composition_digest(tools).ok())
    });
    let definitions = match tools_digest {
        Some(digest) => digest != admitted.tools_digest,
        None => tool_digests(&session.baseline) != tool_digests(&admitted.baseline),
    };
    let tools = *session.launch.selections != admitted.selections
        || session.baseline.tool_names != admitted.baseline.tool_names
        || definitions;
    let system = session.launch.bootstrap.system != admitted.system;
    (tools, system)
}

pub(super) fn identity_without_effort(plan: &Map<String, Value>) -> Result<String, Refusal> {
    let mut plan = plan.clone();
    if let Some(Value::Object(model)) = plan.get_mut("model") {
        model.remove("variant");
    }
    plan::identity(&plan)
}

impl Runner {
    /// A fast check for hosts that would otherwise read their journal to name the step.
    /// The apply path checks again under the session lock.
    pub fn pending_new_view(&self, session_ref: &str, version: u64) -> Result<bool, Refusal> {
        Ok(self.store.snapshot(session_ref, |tx| {
            let point = tx.session_projection::<(Option<String>, Option<u64>, Option<u64>)>(&[
                "$.change.pending.policy",
                "$.change.pending.accepted_view_version",
                "$.change.last_request.view_version",
            ])?;
            Ok(point.is_some_and(|(policy, accepted, rendered)| {
                policy.as_deref() == Some(ON_NEXT_VIEW)
                    && Some(version) > accepted
                    && rendered <= accepted
            }))
        })?)
    }

    /// Apply a pending plan before a request of `run_id`. `step` is the id of the
    /// newest stored message the request carries; it stays the same on retry. The host
    /// checks for a riding point on the old surface first. After `Some`, it plans
    /// compaction again on the returned surface before sending the request.
    ///
    /// Code-mode programs run their own model requests outside the runner. Only their
    /// tool executions reach Thalamus, not model-step planning.
    pub async fn apply_mid_run(
        &self,
        session_ref: &str,
        run_id: &str,
        step: &str,
        riding: Riding,
    ) -> Result<Option<MidRunApplied>, Refusal> {
        let _guard = self.lock(session_ref).await;
        let skip = |reason: &str| {
            tracing::debug!(target: "runner", session = %session_ref, run_id, step, reason,
                "skipping mid-run plan apply");
            Ok(None)
        };
        let Some(session) = self.session(session_ref)? else {
            return skip("no_session");
        };
        let provisional = self.model_plan_request(session_ref, run_id, step)?;
        if let Some(surface) = provisional.as_ref().and_then(Self::model_request_surface) {
            return Ok(Some(surface));
        }
        if self.model_plan_waits(session_ref, &session) && provisional.is_none() {
            return skip("plan_waits_for_model");
        }
        if provisional
            .as_ref()
            .is_some_and(|run| !self.renders_chosen_model(&session, run))
        {
            return skip("plan_waits_for_later_model");
        }
        if session
            .baseline
            .session_capabilities
            .get(MID_RUN_APPLY)
            .and_then(Value::as_bool)
            != Some(true)
            || !super::declares_group(
                &session.harness,
                cortexkit_role_llm_runner::capabilities::SESSION_CHANGE,
            )
            || !self
                .host_for(&session)
                .is_ok_and(|host| host.mid_run_apply(&session.launch))
        {
            return skip("not_declared");
        }
        let native = session
            .host
            .as_ref()
            .map(|host| host.native_id.0.as_str())
            .unwrap_or(&session.session);
        if [session.session.as_str(), native]
            .iter()
            .any(|id| super::fork::billed_by_rows(id))
            || (session.harness == host::OPENCODE2 && self.fork_child(native))
        {
            return skip("fork_session");
        }
        if self.active_run_id(session_ref).as_deref() != Some(run_id) {
            return skip("not_inside_active_run");
        }
        // A catalog-only install has no pending plan. Unlike a run-start install, this
        // path never looks up or merges a discovery candidate into a plan change.
        let Some(pending) = session.change.pending.clone() else {
            return skip("no_pending_plan");
        };
        // A change that touches neither the tools nor the system text (one that changes
        // only display data such as the plan's end-of-turn word) applies at the next
        // run's start whatever its rung, as on the idle and run-start paths: applying it
        // here would record a riding point for a change the model never sees. One that
        // must take back plan notes the model was already sent still applies here, where
        // the history is rebuilt without them.
        if session.change.applies_without_reconcile(&pending) {
            return skip("touches_no_surface");
        }
        let meets_policy = (provisional.is_some() && pending.policy == rungs::IMMEDIATELY)
            || match riding {
                Riding::View(version) => {
                    !pending.reaches_view_point(session.change.rendered_view_version())
                        && pending.reaches_view_point(Some(version))
                }
                _ => matches!(
                    pending.policy.as_str(),
                    cortexkit_role_llm_runner::plan_notes::NOTES_UNTIL_REBUILD
                        | rungs::ON_HISTORY_REBUILD
                        | ON_NEXT_VIEW
                ),
            };
        if !meets_policy {
            return skip("riding_point_does_not_meet_policy");
        }
        if !session.launch.no_tools
            && pending
                .tools
                .iter()
                .flat_map(|(_, names)| names)
                .any(|name| !session.baseline.tool_names.contains(name))
        {
            return skip("offers_new_tool");
        }
        if pending.required
            && pending.tools_changed
            && self.tool_change_at_run_start(&session).is_some()
        {
            return skip("needs_relaunch");
        }
        if pending.step_items != session.step_items
            || pending.user_grants != session.user_grants
            || pending.compaction_added.is_some()
        {
            return skip("changes_more_than_tools_and_system_text");
        }
        // A request is inside its run once the newest message it carries is newer than
        // the message that started the run: a stored reply or tool result of an earlier
        // step. This holds whether or not the run's earlier requests asked the runner (an
        // OpenCode 2 request with nothing to ask for goes out without asking).
        let (step_ordinal, start_ordinal) = self.store.snapshot(session_ref, |tx| {
            let start = match tx
                .run_state::<RunRecord>(run_id)?
                .and_then(|run| run.start_message)
            {
                Some(start) => tx.entry_ordinal(&session.lineage, &start)?,
                None => None,
            };
            Ok((tx.entry_ordinal(&session.lineage, step)?, start))
        })?;
        let Some(step_ordinal) = step_ordinal else {
            return skip("step_message_not_stored");
        };
        let at_start = matches!(riding, Riding::View(_)) && start_ordinal == Some(step_ordinal);
        if !at_start && !start_ordinal.is_some_and(|start| step_ordinal > start) {
            return skip("not_inside_active_run");
        }
        if session
            .change
            .mid_run
            .as_ref()
            .is_some_and(|last| last.run_id == run_id && last.step == step)
        {
            return skip("already_applied_at_step");
        }
        let earlier = session
            .change
            .mid_run
            .as_ref()
            .filter(|last| last.run_id == run_id);
        let removed: Vec<_> = earlier
            .into_iter()
            .flat_map(|last| &last.removed)
            .chain(session.baseline.tool_names.iter())
            .filter(|name| !session.launch.no_tools && !pending.baseline.tool_names.contains(name))
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let former_items = removed
            .iter()
            .filter_map(|name| {
                session
                    .registrations
                    .iter()
                    .find(|item| item.names.contains(name))
                    .map(|item| (item.module_id.clone(), item.preset.clone()))
                    .or_else(|| earlier?.former_items.get(name).cloned())
                    .map(|item| (name.clone(), item))
            })
            .collect();
        let applied = MidRunRecord {
            generation: pending.generation,
            run_id: run_id.to_owned(),
            step: step.to_owned(),
            reason: if at_start {
                super::plan_notes::reasons::NEXT_VIEW
            } else {
                riding.reason()
            }
            .to_owned(),
            removed,
            former_items,
        };
        if let Some(run) = provisional {
            let mut offered = session.clone();
            offered.baseline.applied_generation = pending.generation;
            offered.launch.bootstrap.make_mut().system = pending.system.as_deref().cloned();
            if let Some(definitions) = &pending.tool_definitions {
                offered
                    .frozen
                    .make_mut()
                    .insert(HOST_TOOLS.into(), (**definitions).clone());
            }
            let mut surface = self.structured_surface(session_ref, surface(&offered))?;
            if !applied.removed.is_empty() {
                let names =
                    super::model_names::ModelNames::including_removed(&offered, &applied.removed);
                surface["mid_run_removed_tools"] = json!(applied
                    .removed
                    .iter()
                    .map(|name| names.model_name(name))
                    .collect::<Vec<_>>());
            }
            return self
                .keep_staged_model_plan(
                    session_ref,
                    run,
                    super::model_change::StagedPlan {
                        pending,
                        applied,
                        anchor: step_ordinal,
                        surface,
                    },
                )
                .map(Some);
        }
        let declared_before = billing::declared_part(&session);
        let session = Box::pin(self.commit_change(
            session_ref,
            session,
            &pending,
            false,
            Some(run_id.to_owned()),
            None,
            declared_before,
            None,
            Some((applied, step_ordinal, false)),
        ))
        .await
        .map_err(|error| Refusal::transient(&error.to_string()))?;
        Ok(Some(MidRunApplied {
            generation: pending.generation,
            surface: self.surface_for_active_run(session_ref, &session)?,
        }))
    }

    pub(super) async fn apply_staged_model_plan(
        &self,
        reference: &str,
        session: SessionRecord,
        plan: &super::model_change::StagedPlan,
    ) -> Result<bool, Refusal> {
        if session.baseline.applied_generation >= plan.pending.generation {
            return Ok(false);
        }
        let declared_before = billing::declared_part(&session);
        Box::pin(self.commit_change(
            reference,
            session,
            &plan.pending,
            false,
            Some(plan.applied.run_id.clone()),
            None,
            declared_before,
            None,
            Some((plan.applied.clone(), plan.anchor, true)),
        ))
        .await
        .map_err(|error| Refusal::transient(&error.to_string()))?;
        Ok(true)
    }

    /// The entry ordinal of `mid` in the session's history, when the runner has stored it.
    pub fn stored_entry_ordinal(
        &self,
        session_ref: &str,
        mid: &str,
    ) -> Result<Option<u64>, Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(None);
        };
        Ok(self
            .store
            .snapshot(session_ref, |tx| tx.entry_ordinal(&session.lineage, mid))?)
    }

    /// The entry ordinal of the message that started the session's active run, when the
    /// runner has stored it. Claude Code treats the ordinal as the boundary after its
    /// settled-history cache marker, which sits before the run's starting message
    /// (llm-runner §10.2 riding points).
    pub fn run_start_ordinal(&self, session_ref: &str) -> Result<Option<u64>, Refusal> {
        let Some(run_id) = self.active_run_id(session_ref) else {
            return Ok(None);
        };
        let Some(session) = self.session(session_ref)? else {
            return Ok(None);
        };
        Ok(self.store.snapshot(session_ref, |tx| {
            let Some(start) = tx
                .run_state::<RunRecord>(&run_id)?
                .and_then(|run| run.start_message)
            else {
                return Ok(None);
            };
            tx.entry_ordinal(&session.lineage, &start)
        })?)
    }

    /// A tool change the host installs before delivering the next run's prompt.
    pub(super) fn tool_change_at_run_start<'a>(
        &self,
        session: &'a SessionRecord,
    ) -> Option<&'a PendingPlan> {
        session.change.pending.as_ref().filter(|pending| {
            if !pending.tools_changed {
                return false;
            }
            let (tools, previous) = if session.launch.no_tools {
                (&Value::Null, &Value::Null)
            } else {
                let previous = session.frozen.get(HOST_TOOLS).unwrap_or(&Value::Null);
                let tools = pending.tool_definitions.as_deref().unwrap_or(previous);
                (tools, previous)
            };
            self.host_for(session)
                .is_ok_and(|host| host.tools_at_run_start(pending.required, tools, previous))
        })
    }

    pub(super) async fn refresh(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        // A runner declaring `refresh_relaunch` takes the optional `required` marker, and
        // one declaring `plan_notes` the optional `system_note`.
        let mut request: RelaunchRefreshRequest = self.decode_model_refresh(params, decode)?;
        request.refetch = request.refetch.filter(|providers| !providers.is_empty());
        let session_ref = binding.session_ref()?;
        let mut guard = Some(self.lock(&session_ref).await);
        let Some(mut session) = self.owned(binding)? else {
            return Err(Refusal::not_owner(None));
        };
        let model_choice = self.refresh_model_choice(&request)?;
        let groups = super::groups_for_harness(&session.harness);
        let tool_versions = self.tool_versions_on(&session.harness);
        check_refetch(request.refetch.as_deref(), tool_versions).map_err(Refusal::invalid)?;
        super::plan_notes::check_refresh_policy(&request, groups).map_err(Refusal::invalid)?;
        self.live_session(&session_ref, &session)?;
        let identity = plan::identity(&request.plan)?;
        let without_effort = identity_without_effort(&request.plan)?;
        let spec = plan::PlanSpec::decode_with(
            &request.plan,
            self.implements_compaction_for(&session.harness),
            &super::declared_host_groups(&session.harness),
            self.cache_declared(&session.harness),
        )?;
        let refetch = request.refetch.as_deref().unwrap_or_default();
        if refetch.iter().any(|provider| {
            !spec
                .tool_items
                .iter()
                .chain(&spec.system_text_items)
                .any(|item| &item.provider == provider)
        }) {
            return Err(Refusal::invalid("refetch"));
        }
        if let Some(answer) = standing(&session, &request, &identity, &model_choice)? {
            return Ok(answer);
        }
        self.check_model_offer_host(&session, &model_choice)?;
        // Only a scoped plan can grant `yields` (`notice_yield`). Check before fetching
        // or storing the plan.
        super::delivery::check_yields_owner(
            &request.plan,
            groups,
            session.launch.scope.as_ref().map(|scope| &scope.owner),
        )?;
        // Compare with the latest accepted plan rather than the effective one: that
        // plan already passed model admission, and its fetched surface may still wait.
        // Only the new variant needs checking; even a fresh host model catalog read
        // could fail a change that doesn't select a different model.
        if refetch.is_empty()
            && session.change.plan_without_effort.as_deref() == Some(&without_effort)
        {
            if let (Some(old), Some(raw)) = (
                session.head_selection.plan.as_ref(),
                request.plan.get("model"),
            ) {
                use cortexkit_role_llm_runner::head_selection::PlanModelProblem;
                let mut model = old.clone();
                model.variant = raw
                    .get("variant")
                    .cloned()
                    .map_or(Ok(None), serde_json::from_value)
                    .map_err(|_| {
                        super::head_selection::plan_refusal(PlanModelProblem::Malformed)
                    })?;
                if model.variant != old.variant {
                    let route = crate::management::OpenModel {
                        provider: model.provider.clone(),
                        id: model.model.clone(),
                    };
                    if model.variant.as_deref().is_some_and(|variant| {
                        !self
                            .host_for(&session)
                            .is_ok_and(|host| host.selects_variant(&route, variant))
                    }) {
                        return Err(super::head_selection::plan_refusal(
                            PlanModelProblem::UnsupportedModel,
                        ));
                    }
                    return self.refresh_effort(
                        &session_ref,
                        binding,
                        &session,
                        &request,
                        model_choice,
                        identity,
                        model,
                        &spec,
                    );
                }
            }
        }
        // The plan's model is checked before anything is accepted (`head_selection`).
        let plan_model = self
            .check_plan_model(
                &session_ref,
                &mut guard,
                &Value::Object(request.plan.clone()),
                &session.harness,
                &session.project_root,
                false,
            )
            .await?;
        // A change replaces the tools, the system text and the plan's senders. It may add
        // a compaction item to a session without one, but never remove the item or change
        // its provider, preset or params (compaction contract W2.5). Whether the session
        // is interactive is fixed for its life. Each refusal names its own cause.
        let compaction = compaction_change(spec.compaction.as_ref(), session.compaction.as_ref());
        if compaction == CompactionChange::Refused {
            return Err(compaction_refusal());
        }
        let interactive = self
            .store
            .snapshot(&session_ref, |tx| tx.commands_interactive())?;
        if interactive.is_some_and(|interactive| interactive != spec.interactive) {
            return Err(Refusal::new(
                errors::INVALID_PARAMS,
                "a change may not alter whether the session is interactive",
                Some(json!({"field": "plan", "problem": "fixed_member_changed"})),
            ));
        }
        // A refresh on the owner's newer epoch of the session's scope moves the session to
        // it first, as a send does: the plan is fetched under the scope the owner holds now,
        // since the daemon refuses a route under an epoch that has ended (a head whose
        // scope was registered again after it ended). The host is told now; the record
        // keeps the new epoch only if the change is accepted.
        self.follow_scope(&session_ref, &mut session, binding);
        let scope = session.launch.scope.clone().ok_or_else(|| {
            Refusal::new(
                errors::INVALID_PARAMS,
                "a plan is fetched under the session's scope, and this session has none",
                Some(json!({"field": "plan", "problem": "scope_required"})),
            )
        })?;
        let provider = self.plans.clone().ok_or_else(|| {
            Refusal::new(
                errors::FETCH_UNAVAILABLE,
                "plan providers are not reachable from this module",
                Some(json!({"provider": "", "reason": "unknown_module"})),
            )
        })?;
        let bind = session.session_bind();
        let mut admitted = self
            .session_io_host(
                &session_ref,
                &mut guard,
                plan::fetch_with_refetch(&spec, &provider, &bind.identity, &scope, refetch),
            )
            .await??;
        self.session_io_host(
            &session_ref,
            &mut guard,
            self.admit_step_items(&spec, &session.project_root, session.launch.scope.as_ref()),
        )
        .await??;
        let senders = super::delivery::validate_senders(
            &request.plan,
            super::groups_for_harness(&session.harness),
        )?;
        // The fetch ran without the session's guard: start again from its record. Another
        // change may have been accepted meanwhile, so this one is ordered against the
        // record as it is now: a generation at or below the one accepted since is stale,
        // and an identical change accepted since is answered as a repeat.
        let Some(read) = self.owned(binding)? else {
            return Err(Refusal::not_owner(None));
        };
        if let Some(answer) = standing(&read, &request, &identity, &model_choice)? {
            return Ok(answer);
        }
        // A change applied meanwhile may have given the session the item this one adds,
        // or another: what this change does to the item is judged against the record now.
        let compaction = compaction_change(spec.compaction.as_ref(), read.compaction.as_ref());
        if compaction == CompactionChange::Refused {
            return Err(compaction_refusal());
        }
        // Boxed, as the record is held while the change applies below.
        let read = Box::new(read);
        let mut session = (*read).clone();
        session.observe_head_scope(binding.stamp.as_ref());
        if let Some(scope) = super::send::scope_to_follow(&session, binding) {
            session.launch.scope = Some(scope);
        }
        if tool_versions && session.plan_identity.as_deref() == Some(identity.as_str()) {
            super::tool_discovery::retain_incompatible(&session, refetch, &mut admitted)?;
        }
        if let Some(structured) = session
            .frozen
            .get(cortexkit_role_llm_runner::structured_output::FIELD)
        {
            let mut object = Map::new();
            object.insert(
                cortexkit_role_llm_runner::structured_output::FIELD.to_owned(),
                structured.clone(),
            );
            if let Some(request) = super::structured::parse(&object)? {
                let tools: Vec<String> = admitted
                    .tools
                    .iter()
                    .flat_map(|(_, names)| names.clone())
                    .collect();
                super::structured::admit(&request, &tools)?;
            }
        }
        let (tools_changed, system_changed) = changes(&session, &admitted);
        check_rung(
            &session,
            &request.policy,
            &changed_surfaces(tools_changed, system_changed),
        )?;
        let last_sent_system = match &session.change.pending {
            Some(pending) => pending.system.as_deref().map(String::as_str),
            None => session.launch.bootstrap.system.as_deref(),
        };
        let differs_from_last_sent = admitted.system.as_deref() != last_sent_system;
        if request.policy != ON_NEXT_VIEW
            && groups.contains(&cortexkit_role_llm_runner::capabilities::PLAN_NOTES)
        {
            request
                .check_plan_notes(groups, differs_from_last_sent)
                .map_err(|field| {
                    // A missing note is named as missing: the generic wording reads as if
                    // the owner had sent a bad one. Code and field stay the contract's.
                    if field == "system_note"
                        && differs_from_last_sent
                        && request.system_note.is_none()
                    {
                        Refusal::new(
                            errors::INVALID_PARAMS,
                            NOTE_WANTED,
                            Some(json!({"field": field})),
                        )
                    } else {
                        Refusal::invalid(field)
                    }
                })?;
        }
        super::plan_notes::recover_noted_surface(&mut session);
        let system_note = super::plan_notes::system_differs(
            &session.change,
            system_changed,
            admitted.system.as_deref(),
        )
        .then(|| {
            request.system_note.clone().or_else(|| {
                // A tool-only replacement doesn't need the owner to send the same
                // still-undelivered system note again.
                session.change.pending.as_ref().and_then(|pending| {
                    (!differs_from_last_sent)
                        .then(|| pending.system_note.clone())
                        .flatten()
                })
            })
        })
        .flatten();
        let offered: std::collections::BTreeSet<&String> = admitted
            .tools
            .iter()
            .flat_map(|(_, names)| names.iter())
            .collect();
        let removed: Vec<String> = session
            .baseline
            .tool_names
            .iter()
            .filter(|name| !offered.contains(name))
            .cloned()
            .collect();
        let names = super::model_names::ModelNames::for_session(&session);
        let codemode = (!session.launch.no_tools
            && offered.iter().any(|name| name.as_str() == "codemode"))
        .then(|| self.host_tool_name(&session, names.model_name("codemode")));
        let removal_texts = removed
            .iter()
            .filter_map(|name| {
                let item = session
                    .registrations
                    .iter()
                    .find(|item| item.names.contains(name));
                let arrived = item.is_some_and(|item| {
                    admitted
                        .tools
                        .iter()
                        .any(|(provider, _)| provider == &item.module_id)
                });
                let text = removal_text(
                    name,
                    &self.host_tool_name(&session, names.model_name(name)),
                    codemode.as_deref(),
                    item.map(|item| (item.module_id.as_str(), &item.preset)),
                    &admitted.selections,
                    arrived,
                );
                (text != cortexkit_role_llm_runner::plan_notes::tool_removal(name))
                    .then(|| (name.clone(), text))
            })
            .collect();
        let pending = PendingPlan {
            generation: request.generation,
            policy: request.policy.clone(),
            plan_identity: identity.clone(),
            accepted_lineage: session.lineage.clone(),
            accepted_view_version: (request.policy == ON_NEXT_VIEW)
                .then(|| session.change.rendered_view_version())
                .flatten(),
            system: admitted.system.clone().map(Shared::new),
            selections: Shared::new(admitted.selections.clone()),
            tools: admitted.tools.clone(),
            baseline: admitted.baseline.clone(),
            senders: Shared::new(senders),
            readers: spec.readers.clone(),
            turn_end_word: spec.turn_end_word.clone(),
            reply_method: spec.reply_method,
            answer_check: spec.answer_check.clone(),
            step_items: spec.step_items.clone(),
            user_grants: spec.user_grants.clone(),
            tools_changed,
            tools_digest: Some(admitted.tools_digest.clone()),
            failure: None,
            required: request.required(),
            rich_ui: admitted.rich_ui.clone(),
            rich_ui_answers: admitted.rich_ui_answers.clone(),
            compaction_composition: spec
                .compaction
                .as_ref()
                .map(|item| item.composition.clone()),
            compaction_added: spec
                .compaction
                .clone()
                .filter(|_| compaction == CompactionChange::Added)
                .map(Box::new),
            tool_definitions: self
                .host_for(&session)
                .is_ok_and(|host| host.reinstalls_in_place())
                .then(|| Shared::new(json!(admitted.tool_definitions))),
            routes: admitted.routes,
            system_note,
            system_changed,
            removed,
            removal_texts,
        };
        let run_in_progress = !self.quiescent(&session_ref);
        if pending.policy == ON_NEXT_VIEW {
            session.change.reconcile = None;
        }
        let applies_from_next_run = ready(&session, &pending);
        let mut answer = json!(RefreshReply::new(
            PendingChange {
                generation: request.generation,
                policy: request.policy.clone(),
            },
            run_in_progress,
            applies_from_next_run,
        ));
        session.keep_run_hooks(&self.live_hook_generations(&session_ref)?);
        session.baseline.accepted_generation = request.generation;
        session.baseline.pending = Some(PendingChange {
            generation: request.generation,
            policy: request.policy.clone(),
        });
        // Who may send to and read the session follows the latest accepted plan at once,
        // even mid-run (llm-runner `session.refresh`); the rest of the plan waits for its
        // rung's point. Sends already admitted under the earlier list stand.
        session.senders = pending.senders.clone();
        session.readers = pending.readers.clone();
        // So does the cache policy (`cache_policy`): the next run to start takes it, and
        // a run in progress keeps the one it started with.
        if self.declares_cache_policy(&session.harness) {
            super::cache_policy::accept(session.frozen.make_mut(), spec.cache.as_ref());
        }
        // So does the selected model: a changed `plan.model` governs the next run, with
        // no wait for a tools or text rebuild. An unchanged or absent one records nothing.
        let (another_model, notify_run) = self.accept_model_choice(
            &session_ref,
            &mut session,
            plan_model,
            &model_choice,
            request.generation,
            &mut answer,
        )?;
        let notify_run = notify_run.map(|run| (run, self.waits_of(&session_ref)));
        if another_model {
            tracing::info!(target: "runner", session = %session.session, generation = request.generation, model = ?session.head_selection.current, "a plan change selected the session's model");
        }
        if session.change.pending.is_none() || session.change.pending_since_ms.is_none() {
            session.change.pending_since_ms = Some(self.now());
        }
        session.change.plan_without_effort = Some(without_effort);
        session.change.pending = Some(pending);
        remember(
            &mut session.change.refreshes,
            AcceptedRefresh {
                generation: request.generation,
                plan_identity: identity,
                policy: request.policy.clone(),
                answer: answer.clone(),
                required: request.required(),
                system_note: request.system_note.clone(),
                refetch: request.refetch.clone(),
                model_choice,
            },
        );
        let catalog = session
            .change
            .pending
            .as_ref()
            .expect("accepted plan")
            .plan_identity
            .clone();
        // The plan's fork callers are written with the generation's acceptance, so only a
        // newly accepted generation changes them; a repeat answered above writes nothing.
        let (_, (revoked, hint)) = self
            .write_patch(
                &session_ref,
                &RecordPatch::between(&read, &session),
                |tx, session| {
                    tx.save_tool_catalogs(
                        self.discovers_tools_on(&session.harness),
                        session.baseline.applied_generation,
                        request.generation,
                        &admitted.tool_catalogs,
                        self.now(),
                    )?;
                    tx.put_output_ref_catalog(&catalog, &admitted.reference_slots)?;
                    if another_model {
                        super::head_selection::take_choice(tx, session)?;
                    }
                    let hint = self.log_model_choice_in(
                        tx,
                        &session_ref,
                        notify_run
                            .as_ref()
                            .map(|(run, waits)| (run.as_str(), waits)),
                    )?;
                    let revoked = Self::fork_callers_accepted(tx, &session.harness, &request.plan)?;
                    Ok((revoked, hint))
                },
            )?
            .ok_or_else(|| {
                Refusal::transient("session vanished while a plan change was fetched")
            })?;
        if let Some(wait) = hint {
            self.publish_wait_status(&session_ref, wait);
        }
        self.fork_revoked(&session.harness, &revoked);
        self.plan_looks.now(&session_ref);
        // Who may read the session changed with this write: an open subscription is woken
        // to check its reader against the new plan, and one the plan dropped ends here.
        self.store.window_changed(&session_ref);
        self.kick_refreshed_model_change(&session_ref, &session);
        Box::pin(self.apply_change(&session_ref, &mut guard)).await?;
        Ok(answer)
    }

    /// Reuse the last accepted surface rather than fetching from providers whose
    /// current answers can differ without any change to the plan's fetch items.
    #[allow(clippy::too_many_arguments)]
    fn refresh_effort(
        &self,
        session_ref: &str,
        binding: &Binding,
        read: &SessionRecord,
        request: &RelaunchRefreshRequest,
        model_choice: super::model_change::RefreshChoice,
        identity: String,
        model: cortexkit_role_llm_runner::head_selection::PlanModel,
        spec: &plan::PlanSpec,
    ) -> Result<Value, Refusal> {
        self.live_session(session_ref, read)?;
        let old_catalog = read
            .change
            .pending
            .as_ref()
            .map(|pending| pending.plan_identity.as_str())
            .or(read.plan_identity.as_deref());
        let old_generation = read
            .change
            .pending
            .as_ref()
            .map_or(read.baseline.applied_generation, |pending| {
                pending.generation
            });
        let mut session = read.clone();
        session.observe_head_scope(binding.stamp.as_ref());
        if self.declares_cache_policy(&session.harness) {
            super::cache_policy::accept(session.frozen.make_mut(), spec.cache.as_ref());
        }
        let mut pending = session
            .change
            .pending
            .take()
            .unwrap_or_else(|| PendingPlan {
                generation: request.generation,
                policy: request.policy.clone(),
                plan_identity: identity.clone(),
                accepted_lineage: session.lineage.clone(),
                accepted_view_version: None,
                system: session.launch.bootstrap.system.clone().map(Shared::new),
                selections: session.launch.selections.clone(),
                tools: session
                    .registrations
                    .iter()
                    .map(|registration| {
                        (registration.module_id.clone(), registration.names.clone())
                    })
                    .collect(),
                baseline: session.baseline.clone(),
                senders: session.senders.clone(),
                readers: session.readers.clone(),
                // The plans differ only in effort, so the word is the one in force.
                turn_end_word: session.turn_end_word.clone(),
                reply_method: session.reply_method,
                answer_check: session.answer_check.clone(),
                step_items: session.step_items.clone(),
                user_grants: session.user_grants.clone(),
                tools_changed: false,
                tools_digest: session.change.tools_digest.clone(),
                failure: None,
                required: false,
                rich_ui: super::rich_ui::of_frozen(&session.frozen),
                rich_ui_answers: super::rich_ui::answers(&session).unwrap_or_default(),
                compaction_composition: None,
                compaction_added: None,
                tool_definitions: session.frozen.get(HOST_TOOLS).cloned().map(Shared::new),
                routes: crate::native_tools::tool_routes::frozen(&session.frozen)
                    .unwrap_or_default(),
                system_note: None,
                system_changed: false,
                removed: Vec::new(),
                removal_texts: Default::default(),
            });
        check_rung(&session, &request.policy, &pending.surfaces())?;
        if request.policy == ON_NEXT_VIEW {
            pending.policy = request.policy.clone();
            pending.accepted_view_version = session.change.rendered_view_version();
            session.change.reconcile = None;
        }
        pending.generation = request.generation;
        pending.plan_identity.clone_from(&identity);
        let state = PendingChange {
            generation: request.generation,
            policy: pending.policy.clone(),
        };
        let mut answer = json!(RefreshReply::new(
            state.clone(),
            !self.quiescent(session_ref),
            ready(&session, &pending),
        ));
        let (_, notify_run) = self.accept_model_choice(
            session_ref,
            &mut session,
            Some(model),
            &model_choice,
            request.generation,
            &mut answer,
        )?;
        let notify_run = notify_run.map(|run| (run, self.waits_of(session_ref)));
        session.keep_run_hooks(&self.live_hook_generations(session_ref)?);
        session.baseline.accepted_generation = request.generation;
        session.baseline.pending = Some(state);
        if read.change.pending.is_none() {
            session.change.pending_since_ms = Some(self.now());
        }
        session.change.pending = Some(pending);
        remember(
            &mut session.change.refreshes,
            AcceptedRefresh {
                generation: request.generation,
                plan_identity: identity.clone(),
                policy: request.policy.clone(),
                answer: answer.clone(),
                required: request.required(),
                system_note: request.system_note.clone(),
                refetch: request.refetch.clone(),
                model_choice,
            },
        );
        // As for a fetched change: the fork callers follow the newly accepted generation.
        let (_, (revoked, hint)) = self
            .write_patch(
                session_ref,
                &RecordPatch::between(read, &session),
                |tx, _| {
                    tx.copy_tool_catalogs(
                        old_generation,
                        request.generation,
                        read.baseline.applied_generation,
                    )?;
                    if let Some(old_catalog) = old_catalog {
                        tx.copy_output_ref_catalog(old_catalog, &identity)?;
                    }
                    let hint = self.log_model_choice_in(
                        tx,
                        session_ref,
                        notify_run
                            .as_ref()
                            .map(|(run, waits)| (run.as_str(), waits)),
                    )?;
                    let revoked = Self::fork_callers_accepted(tx, &read.harness, &request.plan)?;
                    Ok((revoked, hint))
                },
            )?
            .ok_or_else(|| Refusal::transient("session vanished while effort was selected"))?;
        if let Some(wait) = hint {
            self.publish_wait_status(session_ref, wait);
        }
        self.fork_revoked(&read.harness, &revoked);
        self.store.window_changed(session_ref);
        self.kick_refreshed_model_change(session_ref, &session);
        Ok(answer)
    }

    pub(super) async fn refresh_policy(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let request: RefreshPolicyRequest = decode(params)?;
        let session_ref = binding.session_ref()?;
        let mut guard = Some(self.lock(&session_ref).await);
        let Some(mut session) = self.owned(binding)? else {
            return Err(Refusal::not_owner(None));
        };
        // `notes_until_rebuild` is a policy only a runner declaring `plan_notes` takes.
        if request.policy != ON_NEXT_VIEW {
            cortexkit_role_llm_runner::plan_notes::check_policy(
                &request.policy,
                super::groups_for_harness(&session.harness),
            )
            .map_err(Refusal::invalid)?;
        }
        self.live_session(&session_ref, &session)?;
        if let Some(earlier) = session
            .change
            .policy_sends
            .iter()
            .find(|send| send.request.send_id == request.send_id)
        {
            return match request.reused_field(&earlier.request) {
                None => Ok(earlier.answer.clone()),
                Some(field) => Err(Refusal::new(
                    errors::SEND_ID_REUSE,
                    "the send_id was used for another request",
                    Some(json!({"field": field})),
                )),
            };
        }
        super::plan_notes::recover_noted_surface(&mut session);
        let Some(pending) = session.change.pending.as_ref() else {
            return Err(self.not_pending(&session, request.generation));
        };
        if request.generation != pending.generation {
            if request.generation < pending.generation {
                return Err(Refusal::new(
                    errors::PENDING_SUPERSEDED,
                    "a later refresh superseded the generation named",
                    Some(json!(PendingSupersededDetail::new(
                        request.generation,
                        pending.generation
                    ))),
                ));
            }
            return Err(Refusal::invalid("generation"));
        }
        check_rung(&session, &request.policy, &pending.surfaces())?;
        // A note can tell the model of a system-text change only in the owner's own
        // words: a change accepted without a `system_note` needs a new refresh carrying
        // one before it can wait under notes.
        if request.policy == cortexkit_role_llm_runner::plan_notes::NOTES_UNTIL_REBUILD
            && super::plan_notes::pending_system_differs(&session.change, pending)
            && pending.system_note.is_none()
        {
            return Err(Refusal::invalid("system_note"));
        }
        let accepted_view_version = if request.policy == ON_NEXT_VIEW {
            session.change.reconcile = None;
            session.change.rendered_view_version()
        } else {
            None
        };
        let pending = session.change.pending.as_mut().expect("pending plan");
        pending.policy = request.policy.clone();
        pending.accepted_view_version = accepted_view_version;
        let changed = PendingChange {
            generation: request.generation,
            policy: request.policy.clone(),
        };
        session.baseline.pending = Some(changed.clone());
        let answer = json!(RefreshPolicyReply::new(changed));
        remember(
            &mut session.change.policy_sends,
            PolicySend {
                request,
                answer: answer.clone(),
            },
        );
        let now = self.now();
        self.store
            .write(&session_ref, |tx| tx.put_session(&session, now))?;
        Box::pin(self.apply_change(&session_ref, &mut guard)).await?;
        Ok(answer)
    }

    /// The refusal for a policy change naming a generation that is no longer pending.
    fn not_pending(&self, session: &SessionRecord, generation: u64) -> Refusal {
        if generation != 0 && generation <= session.baseline.applied_generation {
            return Refusal::new(
                errors::ALREADY_APPLIED,
                "the change was already applied",
                Some(json!(AlreadyAppliedDetail::new(
                    generation,
                    applied_by::FOLD
                ))),
            );
        }
        Refusal::invalid("generation")
    }

    pub(super) async fn flush_prefix(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let request: FlushPrefixRequest = decode(params)?;
        let session_ref = binding.session_ref()?;
        let mut guard = Some(self.lock(&session_ref).await);
        let Some(mut session) = self.owned(binding)? else {
            return Err(Refusal::not_owner(None));
        };
        self.live_session(&session_ref, &session)?;
        if let Some(earlier) = session
            .change
            .flush_sends
            .iter()
            .find(|send| send.send_id == request.send_id)
        {
            return Ok(earlier.answer.clone());
        }
        let answer = json!(FlushPrefixReply::new(
            session.change.pending.as_ref().map(|p| p.generation)
        ));
        session.change.flush_requested = true;
        remember(
            &mut session.change.flush_sends,
            FlushSend {
                send_id: request.send_id,
                answer: answer.clone(),
            },
        );
        let now = self.now();
        self.store
            .write(&session_ref, |tx| tx.put_session(&session, now))?;
        Box::pin(self.apply_change(&session_ref, &mut guard)).await?;
        Ok(answer)
    }

    /// Refuse a change to a session that has expired or ended for good.
    fn live_session(&self, session_ref: &str, session: &SessionRecord) -> Result<(), Refusal> {
        if let Some(at) = session
            .expired_at
            .or_else(|| self.expiry(session_ref, session))
        {
            return Err(Refusal::expired(at));
        }
        if let Some(reason) = &session.ended_reason {
            return Err(Refusal::new("session_ended", reason, None));
        }
        Ok(())
    }

    /// Apply the pending change, or a requested flush, if its point is reached and the
    /// session is at a run boundary: no run in progress, nothing pending, no held call,
    /// and the host idle. Otherwise it waits for the next boundary. Answers whether it
    /// applied.
    pub(super) async fn apply_change(
        &self,
        session_ref: &str,
        guard: &mut Option<SessionGuard>,
    ) -> Result<bool, crate::Error> {
        self.apply_change_inner(session_ref, guard, false).await
    }

    pub(super) async fn apply_change_at_send(
        &self,
        session_ref: &str,
        guard: &mut Option<SessionGuard>,
    ) -> Result<bool, crate::Error> {
        self.apply_change_inner(session_ref, guard, true).await
    }

    async fn apply_change_inner(
        &self,
        session_ref: &str,
        guard: &mut Option<SessionGuard>,
        holds_send_gate: bool,
    ) -> Result<bool, crate::Error> {
        loop {
            let Some((mut session, between_runs)) =
                self.idle_change_session(session_ref, guard).await?
            else {
                return Ok(false);
            };
            if !between_runs
                && session
                    .change
                    .pending
                    .as_ref()
                    .is_some_and(|p| p.tools_changed)
            {
                let Some((current, ())) = self
                    .floor_catalog_io(
                        session_ref,
                        guard,
                        &session,
                        self.refresh_session_reasoning(&session),
                    )
                    .await?
                else {
                    continue;
                };
                if !self.quiescent(session_ref) {
                    return Ok(false);
                }
                session = current;
            }
            return self
                .apply_idle_change(session_ref, guard, holds_send_gate, session, between_runs)
                .await;
        }
    }

    async fn idle_change_session(
        &self,
        session_ref: &str,
        guard: &mut Option<SessionGuard>,
    ) -> Result<Option<(SessionRecord, bool)>, crate::Error> {
        let Some(session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(None);
        };
        if self.tool_change_at_run_start(&session).is_some() {
            return Ok(None);
        }
        if session.change.pending.is_none()
            && session.change.flush_requested
            && self.discovers_tools(&session)
        {
            // Keep an explicit flush until the request that actually rebuilds the prefix.
            return Ok(None);
        }
        // Unchanged model input needs no idle-boundary work. Its generation advances
        // only when a run starts, not when a refresh or the idle sweep visits it.
        if session
            .change
            .pending
            .as_ref()
            .is_some_and(|pending| pending.surfaces().is_empty())
        {
            return Ok(None);
        }
        // A host that installs its surface itself takes a pending change at its next
        // run's start (`run_start_surface`), never here, unless it takes a due change
        // between runs (`Host::applies_between_runs`).
        let between_runs = self.host_for(&session)?.applies_between_runs();
        if session.change.pending.is_some()
            && self.host_for(&session)?.reinstalls_in_place()
            && !between_runs
        {
            return Ok(None);
        }
        let due = match &session.change.pending {
            Some(pending) => ready(&session, pending),
            None => session.change.flush_requested,
        };
        // A parked host is relaunched by the next send, which applies the change then.
        if !due
            || session.parked
            || session.host.is_none()
            || session.ended_reason.is_some()
            || session.expired_at.is_some()
            || !self.quiescent(session_ref)
        {
            return Ok(None);
        }
        let host = session.host.clone().expect("host checked above");
        let state = self
            .session_io_host(
                session_ref,
                guard,
                self.host_for(&session)?.state(&session.key, &host.id),
            )
            .await?;
        if !matches!(state, Ok((host::HostState::Idle, _))) || !self.quiescent(session_ref) {
            return Ok(None);
        }
        // Re-read under the guard: the host reads above ran without it.
        let Some(session) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(None);
        };
        if self.tool_change_at_run_start(&session).is_some() {
            return Ok(None);
        }
        Ok(Some((session, between_runs)))
    }

    async fn apply_idle_change(
        &self,
        session_ref: &str,
        guard: &mut Option<SessionGuard>,
        holds_send_gate: bool,
        mut session: SessionRecord,
        between_runs: bool,
    ) -> Result<bool, crate::Error> {
        let declared_before = billing::declared_part(&session);
        let Some(pending) = session.change.pending.clone() else {
            // A flush with nothing pending: the next request freezes the host's
            // system prefix afresh.
            session.change.flush_requested = false;
            let now = self.now();
            self.store.write(session_ref, |tx| {
                tx.drop_system_prefix()?;
                tx.put_session(&session, now)
            })?;
            return Ok(true);
        };
        // Keep sends out of the boundary while the host installs the tools, but let
        // history ingest and plan admission take the session lock while it works.
        let _move_activity = self
            .store
            .cuts
            .gate
            .enter(session_ref, crate::agent_data::freeze::Work::Write)?;
        if pending.tools_changed && between_runs {
            let _send_gate = if holds_send_gate {
                None
            } else {
                let Ok(gate) = self.send_mutex(session_ref).try_lock_owned() else {
                    return Ok(false);
                };
                Some(gate)
            };
            self.install_between_runs(session_ref, guard, &session, &pending)
                .await?;
            return Ok(false);
        }
        // A host that takes changes between runs is not restarted: it puts the new tools
        // on its process before the next prompt reaches it.
        if pending.tools_changed && !between_runs {
            match self.restart_with(session_ref, &mut session, &pending).await {
                Ok(registrations) => {
                    session.registrations = registrations;
                    session.registrations_generation = Some(pending.generation);
                }
                Err(reason) => {
                    self.record_apply_failure(
                        session_ref,
                        &mut session,
                        &pending,
                        &reason,
                        None,
                        declared_before,
                    )
                    .await?;
                    return Ok(false);
                }
            }
        }
        let run_id = self.active_run_id(session_ref);
        Box::pin(self.commit_change(
            session_ref,
            session,
            &pending,
            pending.tools_changed,
            run_id,
            None,
            declared_before,
            None,
            None,
        ))
        .await?;
        self.set_up_added_provider(session_ref, &pending).await;
        Ok(true)
    }

    /// Install tools outside the session lock. Accepting a newer refresh may replace
    /// the pending change during the install; never write the old session over it.
    /// The first request still verifies the installed tools before applying the change.
    async fn install_between_runs(
        &self,
        session_ref: &str,
        guard: &mut Option<SessionGuard>,
        session: &SessionRecord,
        pending: &PendingPlan,
    ) -> Result<Option<Result<(), String>>, crate::Error> {
        let offer = install_offer(session, pending);
        let installed = self
            .session_io_host(
                session_ref,
                guard,
                self.host_for(session)?.install_tools(&session.key, &offer),
            )
            .await?;
        let Some(mut current) = self.session(session_ref).map_err(|r| r.message)? else {
            return Ok(None);
        };
        let Some(stored) = current.change.pending.clone() else {
            return Ok(None);
        };
        if stored.generation != pending.generation || !ready(&current, &stored) {
            return Ok(None);
        }
        match &installed {
            Ok(()) if stored.failure.is_some() => {
                current
                    .change
                    .pending
                    .as_mut()
                    .expect("checked above")
                    .failure = None;
                self.store
                    .write(session_ref, |tx| tx.put_session(&current, self.now()))?;
            }
            Ok(()) => {}
            Err(reason) => {
                let declared_before = billing::declared_part(&current);
                self.record_apply_failure(
                    session_ref,
                    &mut current,
                    &stored,
                    reason,
                    None,
                    declared_before,
                )
                .await?;
            }
        }
        Ok(Some(installed))
    }

    /// The send gate keeps other deliveries from starting a run while this one installs
    /// tools on the idle host. Steers joining an existing run never install tools.
    pub(super) async fn run_start_tools_preflight(
        &self,
        session_ref: &str,
        guard: &mut Option<SessionGuard>,
        session: &SessionRecord,
        send: &SendRecord,
    ) -> Result<bool, Refusal> {
        let Some(pending) = self
            .tool_change_at_run_start(session)
            .filter(|pending| ready(session, pending))
        else {
            return Ok(true);
        };
        // A prompt held because the process couldn't use an optional change gets one
        // retry on the plan in effect. Reinstalling the failed change here would undo
        // the host's fallback before the retry could start.
        if !pending.required
            && pending.failure.is_some()
            && super::send::replays_aborted_start(send)
        {
            return Ok(true);
        }
        let run = self.store.snapshot(session_ref, |tx| {
            tx.run_summary::<super::read::RunMeta>(&send.run_id)
        })?;
        let Some(run) = run else { return Ok(false) };
        if run.send_id != send.send_id {
            return Ok(true);
        }
        let still_starting = || {
            self.store.snapshot(session_ref, |tx| {
                Ok(tx
                    .run_summary::<super::read::RunMeta>(&send.run_id)?
                    .is_some_and(|run| run.state == "pending")
                    && tx.send::<SendRecord>(&send.send_id)?.is_some_and(|stored| {
                        stored.delivery_id == send.delivery_id
                            && stored.delivered.is_none()
                            && stored.state == super::SendState::Accepted
                    }))
            })
        };
        if run.state != "pending" {
            return Ok(false);
        }
        let Some(host) = &session.host else {
            return Ok(false);
        };
        let state = self
            .session_io_host(
                session_ref,
                guard,
                self.host_for(session)?.state(&session.key, &host.id),
            )
            .await?;
        if !matches!(state, Ok((host::HostState::Idle, _))) {
            return Ok(false);
        }
        let latest = self
            .session(session_ref)?
            .ok_or_else(|| Refusal::transient("session vanished before relaunch"))?;
        if latest
            .change
            .pending
            .as_ref()
            .map(|stored| (&stored.policy, stored.generation))
            != Some((&pending.policy, pending.generation))
        {
            return Ok(false);
        }
        let installed = self
            .install_between_runs(session_ref, guard, &latest, pending)
            .await?;
        if !still_starting()? {
            return Ok(false);
        }
        match installed {
            Some(Ok(())) => Ok(true),
            Some(Err(_)) if !pending.required => Ok(true),
            Some(Err(reason)) => {
                let class =
                    cortexkit_role_llm_runner::errors::run_error_classes::HOST_RELAUNCH_FAILED;
                self.end_run_before_delivery(
                    session_ref,
                    &send.run_id,
                    cortexkit_role_llm_runner::send::REASON_START_REFUSED,
                    cortexkit_role_llm_runner::run::RunError::new(class, reason, class),
                )?;
                Ok(false)
            }
            None => Ok(false),
        }
    }

    /// After a change that added a compaction item applied, its provider gets Setup again
    /// at the session's next step ([`crate::neutral::session::Compaction::setup_again`]):
    /// a step rendered while the install was offered may have set it up already, and its
    /// calls before the change applied were refused.
    async fn set_up_added_provider(&self, session_ref: &str, pending: &PendingPlan) {
        if pending.compaction_added.is_none() {
            return;
        }
        let Some(compaction) = self.compaction() else {
            return;
        };
        if let Err(error) = compaction.sessions.setup_again(session_ref).await {
            tracing::warn!(target: "runner", session = %session_ref, %error,
                "the added compaction provider's next Setup could not be recorded");
        }
    }

    /// Put `pending` in effect on `session` and record it. At a run boundary the host has
    /// already installed it; inside a run the durable surface is what the host will render.
    /// `restarted` says whether its host was restarted on it; `run_id` names the run it
    /// applies to, when the runner knows it. `answer`, when the change answers a plugin's
    /// request, is kept in the same write ([`super::store::Tx::keep_answer_here`]).
    /// `declared_before` is what the module's published list of sessions said about this
    /// one before the change touched it, a restart of its host included
    /// ([`billing::declared_part`]). The list is published again only if the recorded
    /// session differs from that prior declaration.
    ///
    /// Box this future at the call site: it owns a session record across the billing
    /// wait, and embedding it in the reconcile futures makes even unrelated Pi routes
    /// reserve its space on the stack.
    #[allow(clippy::too_many_arguments)]
    async fn commit_change(
        &self,
        session_ref: &str,
        mut session: SessionRecord,
        pending: &PendingPlan,
        restarted: bool,
        run_id: Option<String>,
        answer: Option<&Value>,
        declared_before: billing::DeclaredPart,
        catalog: Option<&super::tool_discovery::Candidate>,
        mid_run: Option<(MidRunRecord, u64, bool)>,
    ) -> Result<SessionRecord, crate::Error> {
        let newer = session
            .change
            .pending
            .as_ref()
            .filter(|latest| latest.generation > pending.generation)
            .cloned();
        let system_changed = session.launch.bootstrap.system.as_deref()
            != pending.system.as_deref().map(String::as_str);
        // A change that leaves the tools and system text as they were sends the model
        // the same prefix, so the frozen prefix stays and no ride reaches the
        // compaction provider; a flush still rebuilds the prefix.
        let surface_changed = pending.tools_changed || system_changed;
        let drop_prefix = surface_changed || (mid_run.is_none() && session.change.flush_requested);
        // Whether the change retires the signed reasoning before it (llm-runner §11.1.1),
        // judged against the tools in effect before they are replaced below.
        let bound = self.session_binds_reasoning(&session);
        let drops_sent_notes = mid_run.is_some()
            && session
                .change
                .notes
                .iter()
                .any(|note| note.lost_at_ms.is_none());
        let moves_floor = (mid_run.is_some()
            || !self
                .host_for(&session)
                .is_ok_and(|host| host.observes_offered_tools()))
            && ((drops_sent_notes && bound)
                || super::signed_floor::change_moves(&session, pending, bound));
        session.launch.bootstrap.make_mut().system = pending.system.as_deref().cloned();
        session.launch.selections = pending.selections.clone();
        crate::native_tools::tool_routes::freeze(session.frozen.make_mut(), &pending.routes);
        super::rich_ui::freeze(session.frozen.make_mut(), pending.rich_ui.as_ref());
        super::rich_ui::freeze_answers(
            session.frozen.make_mut(),
            &pending.rich_ui_answers,
            Some(&pending.plan_identity),
            pending.generation,
        );
        let previous_word =
            super::turn_end_stamp::plan_reply(&session).and_then(|reply| reply.turn_end_word);
        session.plan_identity = Some(pending.plan_identity.clone());
        if newer.is_none() {
            session.senders = pending.senders.clone();
            session.readers = pending.readers.clone();
        }
        session.turn_end_word = pending.turn_end_word.clone();
        session.reply_method = pending.reply_method;
        session.answer_check = pending.answer_check.clone();
        session.step_items = pending.step_items.clone();
        session.user_grants = pending.user_grants.clone();
        // A host that installs the plan's tools itself runs each on the provider whose
        // catalog answered it, as at admission; one that registers its tools at launch
        // had its registrations replaced by its restart, or kept them with tools that
        // didn't change. Either way they now belong to this generation.
        if self
            .host_for(&session)
            .is_ok_and(|host| host.reinstalls_in_place())
        {
            session.registrations =
                super::send::in_place_registrations(&pending.tools, &pending.selections[..]);
        }
        session.registrations_generation = Some(pending.generation);
        if let Some(definitions) = &pending.tool_definitions {
            session
                .frozen
                .make_mut()
                .insert(HOST_TOOLS.into(), (**definitions).clone());
        }
        // Later Setups describe the plan in effect.
        if let (Some(compaction), Some(composition)) = (
            session.compaction.as_mut(),
            pending.compaction_composition.as_ref(),
        ) {
            compaction.composition = composition.clone();
        }
        // An added compaction item: from the next model step on, the session is compacted
        // by that provider, which first gets Setup for the history already there.
        let cleaned_before = session.replies().is_cleaned();
        if session.compaction.is_none() {
            session.compaction = pending.compaction_added.as_deref().cloned();
        }
        // Requests now render tag numbers, so replies are served cleaned of the tags the
        // model echoes. Replies stored before were sealed over their uncleaned form: the
        // reseal pass moves them to the cleaned form's digest, as it does for a session
        // recorded before replies were served cleaned.
        let starts_cleaning = !cleaned_before && session.replies().is_cleaned();
        let generations = (session.baseline.accepted_generation, pending.generation);
        let rungs = session.baseline.rungs.clone();
        let capabilities = session.baseline.session_capabilities.clone();
        session.baseline = pending.baseline.clone();
        session.baseline.accepted_generation = generations.0;
        session.baseline.applied_generation = generations.1;
        // This change builds the whole start of the request anew, so the items that are absent
        // from it are the ones that are absent from the plan in force.
        let absent = session.baseline.absent_items.clone();
        let effective = EffectiveBaseline::new(
            pending.generation,
            applied_by::FOLD,
            pending.plan_identity.clone(),
        );
        session.baseline.effective = Some(effective.with_absent_items(absent));
        session.baseline.pending = newer.as_ref().map(|newer| PendingChange {
            generation: newer.generation,
            policy: newer.policy.clone(),
        });
        session.baseline.rungs = rungs;
        session.baseline.session_capabilities = capabilities;
        if pending.tools_digest.is_some() {
            session.change.tools_digest = pending.tools_digest.clone();
        }
        let reason = mid_run.as_ref().map_or_else(
            || super::plan_notes::apply_reason(&session.change, pending),
            |(applied, _, _)| applied.reason.clone(),
        );
        session.change.pending = newer;
        if mid_run.is_none() {
            session.change.flush_requested = false;
        }
        // The notes stood in for the change until now; the new surface carries it.
        session.change.notes.clear();
        session.change.noted = None;
        session.change.replayed_notes.clear();
        session.change.reconcile = None;
        if session.change.pending.is_none() {
            session.change.pending_since_ms = None;
        }
        // Only a change to the tools or the system text asks the host for a surface-change
        // ride, mid-run or not: without one the provider would fold for a rebuild that
        // doesn't happen.
        session.change.ride_due |= surface_changed;
        if let Some((applied, _, _)) = &mid_run {
            session.change.mid_run = Some(Box::new(applied.clone()));
        }
        let now = self.now();
        let tools_digest = super::signed_floor::offered_tools(&session).digest();
        #[cfg(any(test, feature = "test-seams"))]
        if mid_run.is_some() && self.stops_at(session_ref, BEFORE_MID_RUN_WRITE) {
            return Err("the module stopped before applying the plan".into());
        }
        let rich_ui_enabled = super::declares_group(
            &session.harness,
            cortexkit_role_llm_runner::capabilities::RICH_UI_STAMP,
        );
        let reply_method_enabled = super::reply_method::enabled(&session.harness);
        let word = super::turn_end_stamp::from_applied_word(pending.turn_end_word.as_ref());
        let word_changed = self.serves_turn_end_stamps() && previous_word != word;
        // A run is stamped as it starts, but a host that takes its plan with a run's first
        // request applies the change only then: every reply from here on is written under
        // the new plan, inside a run and at its start alike.
        let stamped = match &mid_run {
            Some((applied, _, _)) => Some(applied.run_id.clone()),
            None => run_id.clone(),
        };
        // Reserve the display position without holding the display lock across the
        // store write. The next step cannot start until this apply returns.
        let order = stamped
            .as_ref()
            .filter(|_| rich_ui_enabled || reply_method_enabled || word_changed)
            .map(|_| self.next_display_order(session_ref));
        let (floored, stamp_control) = self.store.write(session_ref, |tx| {
            use cortexkit_role_llm_runner::live::{
                LiveEvent, ReplyMethodChanged, RichUiChanged, TurnEndWordChanged,
            };

            let mut stamp_control = None;
            let running = match &stamped {
                Some(id) => tx
                    .run_state::<super::RunRecord>(id)?
                    .filter(|run| run.state == "active"),
                None => None,
            };
            if mid_run.is_some() && running.is_none() {
                return Err(rusqlite::Error::InvalidQuery);
            }
            if let Some(mut run) = running {
                let mut model_confirmed = false;
                if let Some((applied, _, true)) = &mid_run {
                    model_confirmed = super::model_change::settle_model_request_in(
                        tx,
                        &session,
                        &mut run,
                        &applied.step,
                    )?;
                    if !model_confirmed {
                        return Err(rusqlite::Error::InvalidQuery);
                    }
                }
                let after_ordinal = match &mid_run {
                    Some((_, ordinal, _)) => *ordinal,
                    None => tx
                        .entry_bounds(&session.lineage)?
                        .map_or(0, |(_, newest)| newest),
                };
                let before = super::rich_ui::latest(run.rich_ui.as_ref(), &run.rich_ui_steps);
                let rich_ui_changed = before != pending.rich_ui.as_ref();
                let method_changed =
                    super::reply_method::latest(run.reply_method, &run.reply_method_steps)
                        != pending.reply_method;
                if rich_ui_changed {
                    run.rich_ui_steps.push(super::rich_ui::StepStamp {
                        after_ordinal,
                        rich_ui: pending.rich_ui.clone(),
                    });
                }
                if method_changed {
                    run.reply_method_steps.push(super::reply_method::StepStamp {
                        after_ordinal,
                        reply_method: pending.reply_method,
                    });
                }
                let stamp_changed = run
                    .turn_end_stamp
                    .as_deref()
                    .and_then(|stamp| stamp.latest())
                    != word.as_ref();
                if stamp_changed {
                    run.turn_end_stamp
                        .get_or_insert_with(Default::default)
                        .change(after_ordinal, word.clone());
                }
                let tracked = super::answer_check::Answered::from_here(tx, &session, &mut run)?;
                if model_confirmed || rich_ui_changed || method_changed || stamp_changed || tracked
                {
                    tx.put_run_state(&run.run_id, &run)?;
                }
                if let Some(order) = order {
                    let rich = (rich_ui_enabled && rich_ui_changed).then(|| {
                        LiveEvent::RichUiChanged(RichUiChanged::new(pending.rich_ui.clone()))
                    });
                    let method = (reply_method_enabled && method_changed).then(|| {
                        LiveEvent::ReplyMethodChanged(ReplyMethodChanged::new(pending.reply_method))
                    });
                    // These controls are the first events in the batch. Fence at the
                    // last one so a page split cannot deliver words between them.
                    let closing_word = word
                        .clone()
                        .filter(|_| word_changed)
                        .map(|word| LiveEvent::TurnEndWordChanged(TurnEndWordChanged::new(word)));
                    for (index, event) in rich
                        .into_iter()
                        .chain(method)
                        .chain(closing_word)
                        .enumerate()
                    {
                        let wal_seq = tx.first_event(json!({"event": event, "_order": order}))?;
                        stamp_control = Some((wal_seq, index as u64));
                    }
                }
            }
            if drop_prefix {
                tx.drop_system_prefix()?;
            }
            if starts_cleaning {
                tx.unmark_replies_resealed()?;
            }
            // The floor goes in this same write, so no request ever carries the new tools
            // without it. A change that moves none keeps the floor's digest that of the
            // tools in effect.
            let floored = moves_floor
                && match &mid_run {
                    Some((applied, ordinal, _)) => super::signed_floor::record_at(
                        tx,
                        applied.step.clone(),
                        *ordinal,
                        tools_digest.clone(),
                    )?,
                    None => super::signed_floor::record(tx, &session, tools_digest.clone())?,
                };
            if !floored {
                super::signed_floor::keep_digest(tx, tools_digest.clone())?;
            }
            tx.put_session(&session, now)?;
            if let Some(catalog) = catalog {
                catalog.commit(tx)?;
            }
            let mut event = json!({"event": "plan_applied", "generation": pending.generation,
                "restarted": restarted, "reason": reason, "run_id": run_id});
            if let Some((applied, _, _)) = &mid_run {
                event["step"] = json!(applied.step);
            }
            tx.event(event);
            if let Some(answer) = answer {
                tx.keep_answer_here(answer, session.plan_identity.as_deref(), now)?;
            }
            Ok((
                floored.then(|| tx.signed_floor()).transpose()?.flatten(),
                stamp_control,
            ))
        })?;
        if let Some((wal_seq, sub_index)) = stamp_control {
            self.fence_display_on_stamp_change(session_ref, wal_seq, sub_index);
        }
        #[cfg(any(test, feature = "test-seams"))]
        if mid_run.is_some() && self.stops_at(session_ref, AFTER_MID_RUN_WRITE) {
            return Err("the module stopped after applying the plan".into());
        }
        if matches!(mid_run, Some((_, _, true))) {
            if let Some(runner) = self.self_ref.upgrade() {
                let session = session.clone();
                tokio::spawn(async move {
                    if let Err(error) = runner
                        .publish_billing_change(Some(declared_before), &session)
                        .await
                    {
                        tracing::warn!(target: "runner", %error, "could not publish the staged plan's billing change");
                    }
                });
            }
        } else {
            self.publish_billing_change(Some(declared_before), &session)
                .await?;
        }
        if let Some(floor) = floored {
            tracing::info!(target: "runner", session = %session_ref, generation = pending.generation,
                through = %floor.through_mid,
                "a plan change invalidated earlier signed reasoning; it is left out from now on");
        }
        // How the session's replies are served is remembered per session;
        // the next read asks the record again.
        if starts_cleaning {
            self.store.content.forget_replies(session_ref);
        }
        if let Some(item) = &pending.compaction_added {
            tracing::info!(target: "runner", session = %session_ref, generation = pending.generation,
                provider = %item.provider, preset = %item.preset,
                "a plan change added a compaction provider; its next step calls Setup");
        }
        // A plugin that stays up learns the new surface from this push before the next
        // request.
        self.store.window_changed(session_ref);
        tracing::info!(target: "runner", session = %session_ref, generation = pending.generation,
            restarted, reason = %reason, run_id = ?run_id,
            step = mid_run.as_ref().map(|(applied, _, _)| applied.step.as_str()),
            "applied a mid-session plan change");
        Ok(session)
    }

    /// Advance a metadata-only plan at a run's start, while the caller holds the
    /// session lock. No host install is needed: the model input is already in effect.
    pub(super) async fn apply_no_surface_at_start(
        &self,
        session_ref: &str,
        generation: Option<u64>,
        run_id: Option<String>,
    ) -> Result<(), Refusal> {
        let Some(generation) = generation else {
            return Ok(());
        };
        let Some(session) = self.session(session_ref)? else {
            return Ok(());
        };
        let Some(pending) = session
            .change
            .pending
            .as_ref()
            .filter(|pending| {
                pending.generation == generation
                    && pending.surfaces().is_empty()
                    && ready(&session, pending)
            })
            .cloned()
        else {
            return Ok(());
        };
        self.set_up_added_provider(session_ref, &pending).await;
        let Some(session) = self.session(session_ref)? else {
            return Ok(());
        };
        if !session.change.pending.as_ref().is_some_and(|current| {
            current.generation == pending.generation
                && current.surfaces().is_empty()
                && ready(&session, current)
        }) {
            return Ok(());
        }
        let declared_before = billing::declared_part(&session);
        Box::pin(self.commit_change(
            session_ref,
            session,
            &pending,
            false,
            run_id,
            None,
            declared_before,
            None,
            None,
        ))
        .await
        .map_err(|error| Refusal::transient(&error.to_string()))?;
        Ok(())
    }

    /// The surface a run starting now must use, on a host that installs it itself
    /// (`Host::reinstalls_in_place`). A pending change that is due (its policy's point
    /// reached: at once for `immediately`, after a cut or rebuild otherwise) is offered
    /// with `install: true`: it is in effect only once the host confirms it read
    /// the installed surface back (`confirm_surface`). The handshake runs before the
    /// run's first model request, so `immediately` reaches exactly the next run.
    pub async fn run_start_surface(&self, session_ref: &str) -> Result<Value, Refusal> {
        let _guard = self.lock(session_ref).await;
        let session = self.finish_reconciled_notes(session_ref).await?;
        let due = due_in_place(&session);
        let value = match due {
            Some(pending) => {
                tracing::info!(target: "runner", session = %session_ref,
                    generation = pending.generation, "offered a plan change for install in place");
                install_offer(&session, pending)
            }
            None => surface(&session),
        };
        self.run_surface_for_start(session_ref, &session, value, true)
    }

    /// Offer a catalog install only on the host's first, full request at a reconcile point.
    /// The host sends the same confirmation it sends for an owner plan install.
    pub async fn discover_run_start_surface(
        &self,
        session_ref: &str,
    ) -> Result<Option<Value>, Refusal> {
        let _guard = self.lock(session_ref).await;
        let session = self.finish_reconciled_notes(session_ref).await?;
        let due = due_in_place(&session);
        let Some(catalog) = self.take_ready_catalogs(session_ref, &session, due)? else {
            return Ok(None);
        };
        let mut value = due.map_or_else(|| surface(&session), |plan| install_offer(&session, plan));
        value["tools"] = catalog.tools;
        value
            .as_object_mut()
            .expect("surface is an object")
            .remove(super::pre_tool::WAITS);
        session.note_hook_waits(&mut value);
        super::model_names::ModelNames::render_surface(&mut value);
        value["install"] = json!(true);
        self.run_surface_for_start(session_ref, &session, value, true)
            .map(Some)
    }

    /// The request's planned view can reach reconciliation after run-start bookkeeping.
    /// Retire the note chain before answering either kind of surface request.
    async fn finish_reconciled_notes(&self, session_ref: &str) -> Result<SessionRecord, Refusal> {
        let session = self
            .session(session_ref)?
            .ok_or_else(|| Refusal::invalid("session_id"))?;
        if let Some(pending) = session.change.pending.as_ref().filter(|pending| {
            !session.change.notes.is_empty()
                && pending.surfaces().is_empty()
                && ready(&session, pending)
        }) {
            self.apply_no_surface_at_start(
                session_ref,
                Some(pending.generation),
                self.active_run_id(session_ref),
            )
            .await?;
            return self
                .session(session_ref)?
                .ok_or_else(|| Refusal::invalid("session_id"));
        }
        Ok(session)
    }

    // Pi may start a queued prompt before the previous turn's end arrives. Its
    // starting surface belongs to that handed prompt, not the older active run.
    fn run_surface_for_start(
        &self,
        reference: &str,
        session: &SessionRecord,
        surface: Value,
        include_other_hosts: bool,
    ) -> Result<Value, Refusal> {
        if !self
            .hosts
            .get(&session.harness)
            .is_some_and(|host| host.journal_ordered_submits(reference, Some(&session.launch)))
        {
            return if include_other_hosts {
                self.structured_surface(reference, surface)
            } else {
                Ok(surface)
            };
        }
        let starting = self
            .starting_run(reference)
            .map_err(|error| Refusal::transient(&error.to_string()))?;
        let Some(starting) = starting else {
            return self.structured_surface(reference, surface);
        };
        let run = self
            .store
            .snapshot(reference, |tx| tx.run_state::<RunRecord>(&starting))?;
        Ok(match run.and_then(|run| run.structured_request) {
            Some(request) => super::structured::apply_surface(surface, &request),
            None => surface,
        })
    }

    /// The session's surface in effect, offering no pending change.
    pub async fn surface_in_effect(&self, session_ref: &str) -> Result<Value, Refusal> {
        let _guard = self.lock(session_ref).await;
        let session = self
            .session(session_ref)?
            .ok_or_else(|| Refusal::invalid("session_id"))?;
        self.surface_for_active_run(session_ref, &session)
    }

    /// The tools a pending plan change adds that `answer` doesn't list, for a host that
    /// registers a tool before a request can carry it. A prompt's admission registers them,
    /// so a run whose first request reaches the change's reconcile point can install it
    /// there instead of being refused for a tool the host doesn't have yet. `None` when the
    /// change adds no tool, or none is pending.
    pub fn pending_tools_to_register(
        &self,
        session_ref: &str,
        answer: &Value,
    ) -> Result<Option<Value>, Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(None);
        };
        if session.launch.no_tools {
            return Ok(None);
        }
        let Some(pending) = session.change.pending.as_ref() else {
            return Ok(None);
        };
        let added = pending
            .tool_definitions
            .as_deref()
            .and_then(|all| tools_not_listed(&as_served(all.clone(), &pending.step_items), answer));
        Ok(added)
    }

    /// [`Self::surface_in_effect`] read from the session's record without taking its lock:
    /// for a host that starts its process while the runner hands it a delivery, which
    /// the runner may do holding that lock.
    pub fn surface_on_record(&self, session_ref: &str) -> Result<Value, Refusal> {
        let session = self
            .session(session_ref)?
            .ok_or_else(|| Refusal::invalid("session_id"))?;
        self.surface_for_active_run(session_ref, &session)
    }

    fn surface_for_active_run(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<Value, Refusal> {
        let mut answer = self.structured_surface(session_ref, surface(session))?;
        if session
            .change
            .mid_run
            .as_ref()
            .is_some_and(|applied| !applied.removed.is_empty())
        {
            let removed = self.mid_run_removed_tools(session_ref)?;
            if !removed.is_empty() {
                let names = super::model_names::ModelNames::including_removed(session, &removed);
                answer["mid_run_removed_tools"] = json!(removed
                    .iter()
                    .map(|name| names.model_name(name))
                    .collect::<Vec<_>>());
            }
        }
        Ok(answer)
    }

    /// Removed names are visible to the gate only while the run that saw them offered
    /// is active. The applied record itself is kept for restart and audit.
    pub fn mid_run_removed_tools(&self, session_ref: &str) -> Result<Vec<String>, Refusal> {
        Ok(self
            .store
            .snapshot(session_ref, |tx| tx.lifetime())?
            .map(|lifetime| lifetime.mid_run_removed)
            .unwrap_or_default())
    }

    pub(super) fn host_tool_name<'a>(
        &self,
        session: &SessionRecord,
        name: &'a str,
    ) -> std::borrow::Cow<'a, str> {
        self.host_for(session)
            .map_or(name.into(), |host| host.model_tool_name(name))
    }

    pub(crate) fn applied_removal_text(&self, session: &SessionRecord, name: &str) -> String {
        let names = super::model_names::ModelNames::including_removed(
            session,
            session
                .change
                .mid_run
                .as_ref()
                .map_or(&[], |last| last.removed.as_slice()),
        );
        let item = session
            .change
            .mid_run
            .as_ref()
            .and_then(|last| last.former_items.get(name));
        let codemode = (!session.launch.no_tools
            && session
                .baseline
                .tool_names
                .iter()
                .any(|name| name == "codemode"))
        .then(|| self.host_tool_name(session, names.model_name("codemode")));
        removal_text(
            name,
            &self.host_tool_name(session, names.model_name(name)),
            codemode.as_deref(),
            item.map(|(provider, preset)| (provider.as_str(), preset)),
            &session.launch.selections,
            item.is_some_and(|(provider, _)| {
                session
                    .registrations
                    .iter()
                    .any(|item| &item.module_id == provider)
            }),
        )
    }

    /// The refusal for a tool removed during the active run, if the call still needs one.
    pub fn mid_run_removal_reason(
        &self,
        session_ref: &str,
        name: &str,
    ) -> Result<Option<String>, Refusal> {
        let (session, lifetime) = self
            .store
            .snapshot(session_ref, |tx| Ok((tx.session()?, tx.lifetime()?)))?;
        let (Some(session), Some(lifetime)) = (session, lifetime) else {
            return Ok(None);
        };
        let names =
            super::model_names::ModelNames::including_removed(&session, &lifetime.mid_run_removed);
        let name = names.plan_name(name);
        Ok(lifetime
            .mid_run_removed
            .iter()
            .any(|tool| tool == name)
            .then(|| self.applied_removal_text(&session, name)))
    }

    /// The run a host is starting: the one pending run whose starting prompt the host
    /// already holds (handed over, or landed in a report the runner hasn't taken in yet).
    /// `None` when no pending run qualifies, or more than one does.
    pub(super) fn starting_run(&self, session_ref: &str) -> Result<Option<String>, crate::Error> {
        let pending = self.store.snapshot(session_ref, |tx| {
            let mut pending = Vec::new();
            for run in tx
                .live_runs::<RunRecord>()?
                .into_iter()
                .filter(|run| run.state == "pending")
            {
                if let Some(send) = tx.send::<super::SendRecord>(&run.send_id)? {
                    pending.push((run.run_id, send.delivery_id));
                }
            }
            Ok(pending)
        })?;
        let mut held = Vec::new();
        for (run, delivery) in pending {
            let receipt = self
                .receipts
                .record(&thalamus_harness::contract::DeliveryId(delivery))?;
            if receipt.is_some_and(|receipt| {
                matches!(
                    receipt.state,
                    thalamus_harness::ledger::ReceiptState::HandedToHost
                        | thalamus_harness::ledger::ReceiptState::Landed { .. }
                )
            }) {
                held.push(run);
            }
        }
        Ok(<[String; 1]>::try_from(held).ok().map(|[run]| run))
    }

    /// The run the runner holds active for the session, if any.
    pub fn active_run_id(&self, session_ref: &str) -> Option<String> {
        self.store
            .read(session_ref, |tx| {
                Ok(tx
                    .live_runs::<RunRecord>()?
                    .into_iter()
                    .rev()
                    .find(|run| run.state == "active" || run.is_spend_paused())
                    .map(|run| run.run_id))
            })
            .ok()
            .flatten()
    }

    /// The host found a model request of a running run carrying tools other than the
    /// run's own surface, changed by other code after the run started, and stopped the
    /// run before that request: it ends `error` with `host_relaunch_failed`.
    pub async fn surface_diverged(&self, session_ref: &str) -> Result<(), Refusal> {
        self.abort_run_start(session_ref, "surface_changed_mid_run")
            .await
    }

    /// The host stopped the starting run before its first model request reached the
    /// provider, or stopped a later request after detecting a changed surface. Record
    /// the error for the next run ending; any pending change remains pending.
    pub async fn abort_run_start(&self, session_ref: &str, reason: &str) -> Result<(), Refusal> {
        let _guard = self.lock(session_ref).await;
        let mut session = self
            .session(session_ref)?
            .ok_or_else(|| Refusal::invalid("session_id"))?;
        // Already recorded: a repeat of the host's report, after the module stopped before
        // keeping its answer, changes nothing.
        if session.change.relaunch_abort.as_deref() == Some(reason) {
            return Ok(());
        }
        session.change.relaunch_abort = Some(reason.to_owned());
        // The starting run isn't named here: the next run to end takes the abort, as it
        // always has.
        session.change.relaunch_abort_run = None;
        tracing::warn!(target: "runner", session = %session_ref, reason,
            "the host stopped a run before its model request: it couldn't use the plan's surface");
        let now = self.now();
        self.store
            .write(session_ref, |tx| tx.put_session(&session, now))?;
        Ok(())
    }

    /// The host's report on installing `generation`. Verified, the change is put in
    /// effect and the answer is that surface. Not verified, the change stays pending with
    /// its failure recorded, as for a failed restart: tools the new plan drops are still
    /// refused at the per-call gate, and the answer is the surface in effect, which the
    /// host must put back. A failed required change answers `abort`: the starting run
    /// must stop before any model request, ending `error` with `host_relaunch_failed`.
    pub async fn confirm_surface(
        &self,
        session_ref: &str,
        generation: u64,
        verified: bool,
        reason: &str,
    ) -> Result<Value, Refusal> {
        self.confirm_surface_with_order(session_ref, generation, verified, reason, None)
            .await
    }

    pub async fn confirm_surface_with_order(
        &self,
        session_ref: &str,
        generation: u64,
        verified: bool,
        reason: &str,
        pi_names: Option<Vec<String>>,
    ) -> Result<Value, Refusal> {
        let mut guard = Some(self.lock(session_ref).await);
        let (mut session, catalog) = loop {
            let session = self
                .session(session_ref)?
                .ok_or_else(|| Refusal::invalid("session_id"))?;
            let catalog = self.offered_catalog(session_ref, &session, Some(generation))?;
            if !verified
                || !(catalog.is_some()
                    || session.change.pending.as_ref().is_some_and(|pending| {
                        pending.generation == generation && pending.tools_changed
                    }))
            {
                break (session, catalog);
            }
            if let Some((current, ())) = self
                .floor_catalog_io(
                    session_ref,
                    &mut guard,
                    &session,
                    self.refresh_session_reasoning(&session),
                )
                .await?
            {
                let catalog = self.offered_catalog(session_ref, &current, Some(generation))?;
                break (current, catalog);
            }
        };
        if let Some(catalog) = &catalog {
            if !verified {
                self.store
                    .write(session_ref, |tx| tx.clear_tool_catalog_candidate())?;
                self.store.step_causes.forget(session_ref);
            }
            if due_in_place(&session).is_none() {
                if verified {
                    let moves_floor = super::signed_floor::definitions_move(
                        &session,
                        &catalog.tools,
                        self.session_binds_reasoning(&session),
                    );
                    session
                        .frozen
                        .make_mut()
                        .insert(HOST_TOOLS.into(), catalog.tools.clone());
                    session.change.tools_digest = Some(catalog.tools_digest.clone());
                    session.change.ride_due = true;
                    session.change.flush_requested = false;
                    let digest = super::signed_floor::offered_tools(&session).digest();
                    self.store.write(session_ref, |tx| {
                        tx.drop_system_prefix()?;
                        if !moves_floor
                            || !super::signed_floor::record(tx, &session, digest.clone())?
                        {
                            super::signed_floor::keep_digest(tx, digest)?;
                        }
                        tx.put_session(&session, self.now())?;
                        catalog.commit(tx)
                    })?;
                    self.store.window_changed(session_ref);
                }
                // For a same-generation offer, Pi still reports the actual tool order.
                return self.confirmed_surface(
                    session_ref,
                    &session,
                    generation,
                    verified,
                    pi_names,
                );
            }
        }
        let declared_before = billing::declared_part(&session);
        let Some(mut pending) = session
            .change
            .pending
            .clone()
            .filter(|pending| pending.generation == generation && ready(&session, pending))
        else {
            // A newer change replaced it, or it already applied: install what is current.
            tracing::info!(target: "runner", session = %session_ref, generation,
                "an install report named no pending change; answered the surface in effect");
            return self.confirmed_surface(session_ref, &session, generation, verified, pi_names);
        };
        tracing::info!(target: "runner", session = %session_ref, generation, verified,
            "the host reported installing a plan change in place");
        if verified {
            if let Some(catalog) = &catalog {
                catalog.merge(&mut pending);
            }
            let applied = {
                let mut applied = session.clone();
                applied.baseline.applied_generation = pending.generation;
                applied.launch.bootstrap.make_mut().system = pending.system.as_deref().cloned();
                if let Some(definitions) = &pending.tool_definitions {
                    applied
                        .frozen
                        .make_mut()
                        .insert(HOST_TOOLS.into(), (**definitions).clone());
                }
                self.run_surface_for_start(session_ref, &applied, surface(&applied), false)?
            };
            // The change applies to the run the host is starting, which the runner holds
            // active only once that run's prompt lands. A run it holds active that already
            // made a model request is an earlier one whose end it hasn't seen yet (Pi starts
            // its next run without waiting for that, `plan_notes::RunStart::Host`), so the
            // change names no run then. OpenCode 2 installs the change for the run's first
            // request itself: by this report the request is marked, and its run is the one
            // that the prompt just landed for.
            let requested = session
                .change
                .last_request
                .as_ref()
                .filter(|_| session.harness != super::host::OPENCODE2)
                .and_then(|mark| mark.run_id.clone());
            let run_id = self
                .active_run_id(session_ref)
                .filter(|run| Some(run) != requested.as_ref());
            // The added provider's next Setup is recorded before the change applies: a
            // repeat of this report after the module stopped between the two finds no
            // pending change once it has applied, and would never record it. Recorded
            // first, a repeat records it again, which changes nothing.
            self.set_up_added_provider(session_ref, &pending).await;
            #[cfg(any(test, feature = "test-seams"))]
            if self.stops_at(session_ref, super::answers::AFTER_SETUP_AGAIN) {
                return Err(Refusal::transient("the module stopped"));
            }
            // The change, its event and this answer are kept in one write.
            Box::pin(self.commit_change(
                session_ref,
                session,
                &pending,
                false,
                run_id,
                Some(&applied),
                declared_before,
                catalog.as_ref(),
                None,
            ))
            .await
            .map_err(|error| Refusal::transient(&error.to_string()))?;
            if let Some(names) = pi_names {
                self.pi_tool_orders.lock().unwrap().insert(
                    session_ref.to_owned(),
                    super::plan_view::PiToolOrder { generation, names },
                );
            }
            return Ok(applied);
        }
        if session.harness == crate::runner::host::PI {
            // Putting the old tool set back can change its order: Pi appends re-added names.
            self.pi_tool_orders.lock().unwrap().remove(session_ref);
        }
        if pending.required {
            session.change.relaunch_abort = Some(reason.to_owned());
            // The host stops the run it is starting, whose prompt it already holds. With
            // no such run to name (a turn a person typed into Pi has no run until its
            // prompt is stored), the next run to end takes the abort.
            session.change.relaunch_abort_run = self
                .starting_run(session_ref)
                .map_err(|error| Refusal::transient(&error.to_string()))?;
        }
        let mut answer =
            self.run_surface_for_start(session_ref, &session, surface(&session), false)?;
        if pending.required {
            answer["abort"] =
                json!(cortexkit_role_llm_runner::errors::run_error_classes::HOST_RELAUNCH_FAILED);
        }
        // The failure, its event and this answer are kept in one write: a repeat of the
        // report finds the change still pending, and would record the failure again.
        self.record_apply_failure(
            session_ref,
            &mut session,
            &pending,
            reason,
            Some(&answer),
            declared_before,
        )
        .await
        .map_err(|error| Refusal::transient(&error.to_string()))?;
        Ok(answer)
    }

    fn confirmed_surface(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        generation: u64,
        verified: bool,
        pi_names: Option<Vec<String>>,
    ) -> Result<Value, Refusal> {
        if verified && session.baseline.applied_generation == generation {
            // A retried Pi confirmation can be the first report after a module restart.
            if let Some(names) = pi_names {
                self.pi_tool_orders.lock().unwrap().insert(
                    session_ref.to_owned(),
                    super::plan_view::PiToolOrder { generation, names },
                );
            }
        }
        self.run_surface_for_start(session_ref, session, surface(session), false)
    }

    /// Restart the session's host on the pending plan, keeping its native session.
    /// Answers the new registrations, or why the restart failed. On failure the host has
    /// been relaunched on the plan in effect, unless that failed too, which the reason
    /// then names and the caller handles by parking the session.
    async fn restart_with(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        pending: &PendingPlan,
    ) -> Result<Vec<Registration>, String> {
        let host = session.host.clone().expect("checked by the caller");
        let selected_host = self.host_for(session).map_err(|error| error.to_string())?;
        selected_host
            .stop(&session.key, &host.id)
            .await
            .map_err(|error| format!("host_stop_failed: {error}"))?;
        session.host = None;
        let mut launch = session.launch.clone();
        launch.server = session.recorded_server().map(str::to_owned);
        launch.selections = pending.selections.clone();
        launch.bootstrap.make_mut().system = pending.system.as_deref().cloned();
        launch.open_id = restart_open_id(session_ref, session);
        session.launches += 1;
        let failure = match selected_host.launch(&session.key, &launch, None).await {
            Ok(launched) => {
                match registration_difference(&pending.tools, &launched.registrations) {
                    None => {
                        session.host = Some(launched.session);
                        session.content = launched.content.or(session.content.take());
                        session.host_model = launched.model;
                        return Ok(launched.registrations);
                    }
                    Some(difference) => {
                        let _ = selected_host.stop(&session.key, &launched.session.id).await;
                        format!("plan_stale: {difference}")
                    }
                }
            }
            Err(reply) => format!(
                "launch_refused: {}",
                reply["error"].as_str().unwrap_or("unknown")
            ),
        };
        // Bring the host back on the plan in effect, so the session keeps working.
        match self.relaunch(session_ref, session).await {
            Ok(()) => Err(failure),
            Err(fallback) => Err(format!("{failure}; fallback failed: {}", fallback.reason)),
        }
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub async fn restart_unchanged_plan_for_test(
        &self,
        reference: &str,
    ) -> Result<SessionRecord, String> {
        let mut session = self.session(reference).unwrap().unwrap();
        let pending = serde_json::from_value(json!({
            "generation":session.baseline.applied_generation,
            "policy":"idle",
            "plan_identity":session.plan_identity,
            "accepted_lineage":session.lineage,
            "selections":session.launch.selections,
            "tools":[],
            "baseline":session.baseline,
            "tools_changed":false,
        }))
        .unwrap();
        self.restart_with(reference, &mut session, &pending).await?;
        Ok(session)
    }

    async fn record_apply_failure(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        pending: &PendingPlan,
        reason: &str,
        answer: Option<&Value>,
        declared_before: billing::DeclaredPart,
    ) -> Result<(), crate::Error> {
        let offered: std::collections::BTreeSet<&String> = pending
            .tools
            .iter()
            .flat_map(|(_, names)| names.iter())
            .collect();
        let withheld: Vec<String> = session
            .baseline
            .tool_names
            .iter()
            .filter(|name| !offered.contains(name))
            .cloned()
            .collect();
        let attempts = pending.failure.as_ref().map_or(0, |f| f.attempts) + 1;
        let failure = ApplyFailure {
            reason: reason.to_owned(),
            attempts,
            last_attempt_ms: self.now(),
            withheld,
        };
        if let Some(stored) = session.change.pending.as_mut() {
            stored.failure = Some(failure);
        }
        // If the host could not even be brought back on the plan in effect, the session
        // is parked: the next send relaunches it, and recovery retries until then.
        if session.host.is_none() {
            session.parked = true;
        }
        tracing::warn!(target: "runner", session = %session_ref, generation = pending.generation,
            attempts, reason, "a plan change could not restart the host; it stays pending");
        let now = self.now();
        let generation = pending.generation;
        // Persist the owner's `session_refresh_failed` event on the control lane;
        // `session.baseline`'s `pending_failure` lets the owner recover the failure if it
        // misses this event.
        let notice = cortexkit_role_llm_runner::live::SessionRefreshFailed::new(
            &session.session,
            generation,
            reason,
        );
        let mut event = json!(notice);
        event["type"] = json!(cortexkit_role_llm_runner::live::event_types::SESSION_REFRESH_FAILED);
        self.store.write(session_ref, |tx| {
            tx.put_session(session, now)?;
            tx.event(json!({"event": event, "attempts": attempts}));
            if let Some(answer) = answer {
                tx.keep_answer_here(answer, session.plan_identity.as_deref(), now)?;
            }
            Ok(())
        })?;
        self.publish_billing_change(Some(declared_before), session)
            .await?;
        Ok(())
    }
}

/// The `pending_failure` member of a `session.baseline` answer: the pending generation
/// and its failed install or restart details.
pub(super) fn pending_failure(session: &SessionRecord) -> Option<Value> {
    let pending = session.change.pending.as_ref()?;
    let failure = pending.failure.as_ref()?;
    Some(
        json!({"generation": pending.generation, "reason": failure.reason,
        "attempts": failure.attempts, "last_attempt_ms": failure.last_attempt_ms}),
    )
}

/// The launch id for a change's restart. Derived, as a relaunch's is, rather than random:
/// the host manager answers a repeated open id with the host it already started, so a
/// restart retried after a crash reuses that host instead of starting a second one. The
/// `change` suffix keeps it apart from a plain relaunch's id at the same launch count,
/// which opens a different plan.
fn restart_open_id(session_ref: &str, session: &SessionRecord) -> uuid::Uuid {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(format!(
        "{session_ref}:{}:{}:change",
        session.lineage_no, session.launches
    ));
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_random_bytes(bytes).into_uuid()
}

/// The first fetched provider whose registered tool-name set differs from its catalog.
/// `None` if every fetched provider matches; providers outside `offered` are not checked.
pub(super) fn registration_difference(
    offered: &[(String, Vec<String>)],
    registrations: &[Registration],
) -> Option<String> {
    for (provider, names) in offered {
        let registered: std::collections::BTreeSet<&str> = registrations
            .iter()
            .filter(|r| &r.module_id == provider)
            .flat_map(|r| r.names.iter().map(String::as_str))
            .collect();
        let expected: std::collections::BTreeSet<&str> = names.iter().map(String::as_str).collect();
        if registered != expected {
            return Some(format!(
                "{provider} registered {registered:?}, expected {expected:?}"
            ));
        }
    }
    None
}

#[cfg(test)]
mod mid_run_tests;
#[cfg(test)]
mod tests;
