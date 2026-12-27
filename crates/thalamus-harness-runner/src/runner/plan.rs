//! The fetch plan core sends on a session's first `session.send` (and on
//! `session.adopt`), in the shape the runner admits:
//! `{tool_items, system_text_items, compaction_item?, step_transform_items, composition,
//! composition_digest, ...}`. This file handles decoding and the admission checks
//! that need no provider ([`PlanSpec::decode_with`]), the plan's
//! identity ([`identity`]), and the provider fetches ([`fetch`]), which turn the plan
//! into the system text, the native-tool selections and the frozen baseline.
//!
//! What this runner does not declare is refused here by name: a compaction item (or
//! `composition.compaction`) while `compaction` is undeclared, step transforms while
//! hooks are undeclared, optional tool items, which need the
//! `fetch-plan-optional-tools/v1` token this runner does not advertise.
//!
//! A `system_text` item may name no preset: this runner declares `system_text_default`
//! and forwards such an item unchanged, once the daemon catalog shows its provider
//! declares `system-text-default/v1` ([`fetch`]).
//!
//! A tool item may omit `preset` to use its provider's default variant (`tool-provider/v1`
//! §3). The runner preserves the omission in the request and native-tool selection.
//! A compaction item requires a nonempty preset. Plan identity is computed from the
//! received object, not the fetched results.
use super::Refusal;
use crate::native_tools::{
    fetch_plan_catalog as fetch_catalog, All, Allow, OpenSessionError, Provider, Selection,
};
use cortexkit_role_llm_runner::{
    baseline::{AbsentItem, Baseline, BaselineItem},
    errors,
    tool_routes::{self, ToolRoutes},
};
use cortexkit_role_step_transform_provider::{
    errors::runner_codes::PLAN_USER_GRANTS,
    grant::{check_runner_takes_grants, plan_user_grants, UserGrant, USER_GRANTS_FIELD},
};
use cortexkit_role_tool_provider::catalog::{composition_digest, CatalogRequest, SystemTextItem};
use serde_json::{json, Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

/// Shared time budget for the catalog fetches of one plan admission.
pub const ADMISSION_DEADLINE: Duration = Duration::from_secs(10);

/// Installation-selected plan and scope for a person-started head. Selection stays
/// outside admission: admission still decodes and fetches the plan's providers.
pub struct HeadPlan {
    pub plan: Map<String, Value>,
    pub scope: crate::management::SessionScope,
}

#[async_trait::async_trait]
pub trait HeadPlanSource: Send + Sync {
    async fn plan(&self, request: &super::pi_attach::OpenRequest) -> Result<HeadPlan, Refusal>;
}

/// A source that refuses every attach rather than supplying empty tools or system
/// text, for a process without an attested identity to ask core with.
pub struct UnavailableHeadPlan;

#[async_trait::async_trait]
impl HeadPlanSource for UnavailableHeadPlan {
    async fn plan(&self, _request: &super::pi_attach::OpenRequest) -> Result<HeadPlan, Refusal> {
        Err(Refusal::new(
            errors::FETCH_UNAVAILABLE,
            "head plan source is unavailable",
            None,
        ))
    }
}
/// System texts are joined with this separator (join version 1); an empty text adds
/// nothing.
pub const SYSTEM_JOIN: &str = "\n\n";

/// Tools as `(name, capability tags)`, in a provider's catalog order.
pub type Tools = Vec<(String, Vec<String>)>;

/// One plan item: a provider module, its preset (absent when the item names none)
/// and its params, carried verbatim.
///
/// `tool-provider/v1` §3 takes `preset` as optional on the catalog request: "Absent means
/// the provider's default variant; an encoder omits the member rather than sending `null`."
/// The runner carries the plan's absence through to the request, the selection and the
/// baseline, and never substitutes a default or an empty string for it.
#[derive(Clone, Debug, PartialEq)]
pub struct PlanItem {
    pub provider: String,
    pub preset: Option<String>,
    pub params: Map<String, Value>,
    pub optional: bool,
    pub output_refs: bool,
    pub routes: Option<ToolRoutes>,
}

/// A decoded plan that passed every check admission can make without a provider.
#[derive(Clone, Debug)]
pub struct PlanSpec {
    pub tool_items: Vec<PlanItem>,
    pub system_text_items: Vec<PlanItem>,
    pub composition: Map<String, Value>,
    pub composition_digest: String,
    /// The plan's identity: SHA-256 over its JCS bytes as received.
    pub identity: String,
    /// The session's compaction provider, with the members Setup passes verbatim.
    pub compaction: Option<crate::neutral::session::Item>,
    pub interactive: bool,
    /// The plan's step-transform items, checked against their providers at admission.
    pub(crate) step_items: Vec<super::step_transform::StepItem>,
    /// What the user allows step-transform providers beyond their declarations.
    pub(crate) user_grants: Vec<UserGrant>,
    /// The modules the plan names as readers (llm-runner `app_readers`): with a list,
    /// only they, the owner and the compaction provider read the session.
    pub readers: Option<Vec<String>>,
    /// The plan's session cache policy (`plan.cache`), taken only where the session's
    /// host declares `cache_policy`.
    pub cache: Option<cortexkit_role_llm_runner::cache::Cache>,
    /// The plan's end-of-turn word (llm-runner `turn_end_word`), taken only where the
    /// session's host declares the group. Display data for apps: it is kept with the plan
    /// and served on `session.plan_view` once the plan applies, and never reaches the
    /// model, a run or a stored message.
    pub turn_end_word: Option<String>,
    pub reply_method: Option<super::reply_method::ReplyMethod>,
}

/// What a plan admits to: the joined system text, one module-named native-tool
/// selection per tool item, and the baseline to freeze.
#[derive(Clone, Debug)]
pub struct Admitted {
    pub(crate) reference_slots: super::output_refs::Catalog,
    pub(crate) tool_catalogs: Vec<super::tool_discovery::Catalog>,
    pub system: Option<String>,
    pub selections: Vec<Selection>,
    /// Tool names per provider, in model-facing order, as the fetch answered them.
    pub tools: Vec<(String, Vec<String>)>,
    /// Definitions from the same fetch that supplied the frozen baseline.
    pub tool_definitions: Vec<Value>,
    pub(crate) routes: crate::native_tools::tool_routes::OfferedRoutes,
    /// SHA-256 over the JCS bytes of `tool_definitions`: what the host registers. A
    /// provider's catalog digest may move with the plan's composition while every
    /// definition stays the same, so a plan change compares this instead.
    pub tools_digest: String,
    pub baseline: Baseline,
    /// The rich UI stamp the fetched system-text answers agree on, if any declares one.
    pub rich_ui: Option<cortexkit_role_llm_runner::rich_ui::RichUiStamp>,
    pub(crate) rich_ui_answers: Vec<super::rich_ui::Answer>,
}

fn invalid(field: impl Into<String>) -> Refusal {
    Refusal::invalid(field)
}

/// The contract's `output_refs` check walks every item list of a plan, and the
/// compaction item, in one call.
pub(crate) fn check_output_refs(plan: &Value, groups: &[&str]) -> Result<(), Refusal> {
    let advertised = groups.contains(&cortexkit_role_llm_runner::capabilities::OUTPUT_REFS);
    cortexkit_role_llm_runner::output_refs::check_plan(plan, advertised).map_err(invalid)
}

/// SHA-256 over the JCS bytes of the whole plan as received: the identity `plan_drift`
/// and `session.adopt` compare.
pub fn identity(plan: &Map<String, Value>) -> Result<String, Refusal> {
    composition_digest(&Value::Object(plan.clone())).map_err(|_| invalid("plan"))
}

fn items(
    plan: &Map<String, Value>,
    list: &str,
    optional_allowed: bool,
) -> Result<Vec<PlanItem>, Refusal> {
    let field = format!("plan.{list}");
    let array = plan
        .get(list)
        .and_then(Value::as_array)
        .ok_or_else(|| invalid(&field))?;
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for (index, item) in array.iter().enumerate() {
        let at = format!("{field}[{index}]");
        let object = item.as_object().ok_or_else(|| invalid(&at))?;
        if let Some(name) = object.keys().find(|k| {
            !matches!(
                k.as_str(),
                "provider" | "preset" | "params" | "optional" | "output_refs"
            ) && !(list == "tool_items" && k.as_str() == "routes")
        }) {
            return Err(invalid(format!("{at}.{name}")));
        }
        let provider = object
            .get("provider")
            .and_then(Value::as_str)
            .filter(|p| !p.is_empty())
            .ok_or_else(|| invalid(format!("{at}.provider")))?;
        // A named preset is a string, never `null`: encoders leave the member out instead.
        let preset = match object.get("preset") {
            None => None,
            Some(Value::String(preset)) => Some(preset.clone()),
            Some(_) => return Err(invalid(format!("{at}.preset"))),
        };
        let params = object
            .get("params")
            .and_then(Value::as_object)
            .ok_or_else(|| invalid(format!("{at}.params")))?;
        let optional = match object.get("optional") {
            None => false,
            // Producers omit the member rather than write `false`, and only `true` is
            // an encoding this runner admits.
            Some(Value::Bool(true)) if optional_allowed => true,
            Some(_) => return Err(invalid(format!("{at}.optional"))),
        };
        if !seen.insert(provider.to_owned()) {
            return Err(invalid(&field));
        }
        out.push(PlanItem {
            provider: provider.into(),
            preset,
            params: params.clone(),
            optional,
            output_refs: object
                .get("output_refs")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            routes: object
                .get("routes")
                .map(|value| serde_json::from_value(value.clone()))
                .transpose()
                .map_err(|_| invalid(tool_routes::field(index)))?,
        });
    }
    Ok(out)
}

/// The composition's tool list for each provider, after checking it is in canonical
/// order (providers by id, tools by name, each tool's capabilities, all bytewise and
/// without repeats).
pub(super) fn composed(
    composition: &Map<String, Value>,
) -> Result<BTreeMap<String, Tools>, Refusal> {
    let refuse = || invalid("plan.composition");
    let providers = composition
        .get("providers")
        .and_then(Value::as_array)
        .ok_or_else(refuse)?;
    let mut out = BTreeMap::new();
    let mut last: Option<String> = None;
    for entry in providers {
        let provider = entry["provider"].as_str().ok_or_else(refuse)?.to_owned();
        if last.as_ref().is_some_and(|last| *last >= provider) {
            return Err(refuse());
        }
        let mut tools = Vec::new();
        let mut last_tool: Option<String> = None;
        for tool in entry["tools"].as_array().ok_or_else(refuse)? {
            let name = tool["name"].as_str().ok_or_else(refuse)?.to_owned();
            if last_tool.as_ref().is_some_and(|last| *last >= name) {
                return Err(refuse());
            }
            let capabilities = tool["capabilities"]
                .as_array()
                .ok_or_else(refuse)?
                .iter()
                .map(|c| c.as_str().map(str::to_owned).ok_or_else(refuse))
                .collect::<Result<Vec<_>, _>>()?;
            if capabilities.windows(2).any(|w| w[0] >= w[1]) {
                return Err(refuse());
            }
            last_tool = Some(name.clone());
            tools.push((name, capabilities));
        }
        last = Some(provider.clone());
        out.insert(provider, tools);
    }
    Ok(out)
}

/// The plan's `compaction_item`: `{provider, preset, params?}`, carried verbatim. The
/// preset names the session's role, which llm-runner requires and Setup carries
/// unchanged.
fn compaction_item(
    plan: &Map<String, Value>,
    composition: &Map<String, Value>,
) -> Result<Option<crate::neutral::session::Item>, Refusal> {
    let field = PLAN_COMPACTION_ITEM_FIELD;
    cortexkit_role_llm_runner::compaction::check_plan(plan).map_err(invalid)?;
    let Some(item) = plan.get("compaction_item").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let object = item.as_object().ok_or_else(|| invalid(field))?;
    if let Some(name) = object
        .keys()
        .find(|k| !matches!(k.as_str(), "provider" | "preset" | "params"))
    {
        return Err(invalid(format!("{field}.{name}")));
    }
    let provider = object
        .get("provider")
        .and_then(Value::as_str)
        .filter(|p| !p.is_empty())
        .ok_or_else(|| invalid(format!("{field}.provider")))?;
    let preset = object
        .get("preset")
        .and_then(Value::as_str)
        .filter(|p| !p.is_empty())
        .ok_or_else(|| invalid(format!("{field}.preset")))?;
    let params = match object.get("params") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(params)) => params.clone(),
        Some(_) => return Err(invalid(format!("{field}.params"))),
    };
    Ok(Some(crate::neutral::session::Item {
        provider: provider.into(),
        preset: preset.into(),
        params,
        composition: composition.clone(),
    }))
}

/// The plan member a refused compaction item is named by.
const PLAN_COMPACTION_ITEM_FIELD: &str = "plan.compaction_item";

/// Refuses a plan whose preset-less `system_text` item names a provider that does not
/// declare `system-text-default/v1` in the daemon catalog. llm-runner's contract
/// (`CONTRACT.md` §10.1) makes this `system_text_preset_required`, naming the provider
/// module in `detail.provider`: terminal, never timed, and nothing written or forwarded.
/// It runs before any provider fetch, so no fetch can forward an item that would be
/// refused. A provider that declares it answers the item with its default text, and the
/// runner never invents a preset for it.
async fn preset_less_system_text_checked(
    plan: &PlanSpec,
    provider: &Arc<dyn Provider>,
) -> Result<(), Refusal> {
    let Some(first) = plan.system_text_items.iter().find(|i| i.preset.is_none()) else {
        return Ok(());
    };
    // The catalog answers whether each provider declares the fact. When it cannot be
    // read, the item's provider counts as unreachable, like any other module the
    // catalog cannot confirm, rather than as one that refuses the item.
    let declared: BTreeSet<String> = provider
        .system_text_default_modules()
        .await
        .map_err(|error| {
            tracing::warn!(target: "runner", ?error, provider = %first.provider,
                "the module catalog could not be read to check system text defaults");
            fetch_unavailable(&first.provider, "unknown_module", None)
        })?
        .into_iter()
        .collect();
    for item in plan.system_text_items.iter().filter(|i| i.preset.is_none()) {
        if !declared.contains(&item.provider) {
            let detail = errors::SystemTextPresetRequiredDetail::new(&item.provider);
            return Err(Refusal::new(
                errors::SYSTEM_TEXT_PRESET_REQUIRED,
                &format!(
                    "system-text provider {} names no preset and does not declare system-text-default/v1",
                    item.provider
                ),
                Some(json!(detail)),
            ));
        }
    }
    Ok(())
}

impl PlanSpec {
    /// Decode `plan` and make every check that needs no provider. `compaction_declared`
    /// is whether this runner hosts a compaction provider for the session.
    /// `groups` are the capability groups this runner declares. A `cache` member is
    /// refused by name, as on a runner that doesn't declare `cache_policy`.
    pub fn decode(
        plan: &Map<String, Value>,
        compaction_declared: bool,
        groups: &[&str],
    ) -> Result<Self, Refusal> {
        Self::decode_with(plan, compaction_declared, groups, Default::default())
    }

    /// [`Self::decode`], also taking the plan's session cache policy (`plan.cache`) when
    /// `cache` says the session's host declares the group, checked as the contract asks
    /// before anything is accepted (`runner::cache_policy`).
    pub fn decode_with(
        plan: &Map<String, Value>,
        compaction_declared: bool,
        groups: &[&str],
        cache: super::cache_policy::Declared,
    ) -> Result<Self, Refusal> {
        let plan_value = Value::Object(plan.clone());
        check_output_refs(&plan_value, groups)?;
        tool_routes::check_plan(
            &plan_value,
            groups.contains(&cortexkit_role_llm_runner::capabilities::TOOL_ROUTES),
        )
        .map_err(invalid)?;
        const MEMBERS: &[&str] = &[
            "tool_items",
            "system_text_items",
            "compaction_item",
            "step_transform_items",
            USER_GRANTS_FIELD,
            "composition",
            "composition_digest",
            "senders",
            "interactive",
            "readers",
            // The selected model (`head_selection`): checked on a harness that declares
            // the group, and otherwise left uninterpreted, as the contract asks.
            "model",
            // Who may prepare forks (llm-runner `fork_answer`): its shape is checked at
            // dispatch on a harness that declares the group, and otherwise left
            // uninterpreted, as the contract asks.
            "fork_callers",
            // The display-only end-of-turn word (llm-runner `turn_end_word`): refused by
            // name below unless the session's host declares the group.
            "turn_end_word",
            "reply_method",
        ];
        if let Some(name) = plan
            .keys()
            .find(|k| !MEMBERS.contains(&k.as_str()) && !(cache.group && k.as_str() == "cache"))
        {
            return Err(invalid(format!("plan.{name}")));
        }
        let cache = if cache.group {
            super::cache_policy::check_plan(plan, cache.tool_waits)?
        } else {
            None
        };
        super::delivery::validate_senders(plan, groups)?;
        // A word on a host that doesn't declare the group, or one of the wrong shape, is
        // refused naming `plan.turn_end_word` before anything is fetched or written.
        cortexkit_role_llm_runner::turn_end_word::check_plan(plan, groups).map_err(invalid)?;
        let turn_end_word =
            cortexkit_role_llm_runner::turn_end_word::plan_turn_end_word(plan).map_err(invalid)?;
        cortexkit_role_llm_runner::reply_method::check_plan(plan, groups).map_err(invalid)?;
        let reply_method =
            cortexkit_role_llm_runner::reply_method::plan_reply_method(plan).map_err(invalid)?;
        cortexkit_role_llm_runner::app_readers::check_plan(plan, groups).map_err(invalid)?;
        let readers =
            cortexkit_role_llm_runner::app_readers::plan_readers(plan).map_err(invalid)?;
        let interactive =
            cortexkit_role_llm_runner::user_commands::check_interactive(plan).map_err(invalid)?;
        let composition = plan
            .get("composition")
            .and_then(Value::as_object)
            .ok_or_else(|| invalid("plan.composition"))?;
        // The item's own shape is checked first, so an item without its required
        // preset is refused naming `plan.compaction_item.preset` on every runner.
        let compaction = compaction_item(plan, composition)?;
        // Without a compaction service a plan naming a provider is refused in either
        // spelling (`compaction_item` or `composition.compaction`).
        let carries_compaction = compaction.is_some() || composition.contains_key("compaction");
        if carries_compaction && !compaction_declared {
            return Err(invalid(PLAN_COMPACTION_ITEM_FIELD));
        }
        let step_items = super::step_transform::decode(plan)?;
        let user_grants = plan_user_grants(plan).map_err(|_| invalid(PLAN_USER_GRANTS))?;
        check_runner_takes_grants(&user_grants, groups).map_err(invalid)?;
        // `tool-provider/v1` §3 takes a catalog request's `preset` as optional, so items
        // name one or none. A preset-less `system_text` item is checked against the daemon
        // catalog before any fetch ([`fetch`]).
        let tool_items = items(plan, "tool_items", false)?;
        let system_text_items = items(plan, "system_text_items", true)?;
        let listed = composed(composition)?;
        // The composition lists every provider the plan names in any of its item kinds. A
        // provider that only compacts or only transforms steps has no tool or system-text
        // item, and its composer lists it all the same, with no tools. So: every provider
        // of a tool or text item must be listed, since its tools are looked up there, and
        // every listed provider must be named by some item of the plan.
        let named: BTreeSet<&str> = tool_items
            .iter()
            .chain(&system_text_items)
            .map(|i| i.provider.as_str())
            .collect();
        let serving: BTreeSet<&str> = compaction
            .iter()
            .map(|item| item.provider.as_str())
            .chain(step_items.iter().map(|item| item.provider.as_str()))
            .collect();
        let listed_names: BTreeSet<&str> = listed.keys().map(String::as_str).collect();
        if !named.is_subset(&listed_names)
            || listed_names
                .iter()
                .any(|provider| !named.contains(provider) && !serving.contains(provider))
        {
            return Err(invalid("plan.composition"));
        }
        let digest = plan
            .get("composition_digest")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("plan.composition_digest"))?;
        let computed = composition_digest(&Value::Object(composition.clone()))
            .map_err(|_| invalid("plan.composition"))?;
        if digest != computed {
            return Err(invalid("plan.composition_digest"));
        }
        // The plugin lets OpenCode's inert error reporter bypass execution gating.
        // No provider tool may replace that reporter and inherit its exemption.
        if listed.values().flatten().any(|(name, _)| name == "invalid") {
            return Err(Refusal::new(
                "reserved_tool_name",
                "invalid is reserved for OpenCode's internal error reporter",
                Some(json!({"field": "plan.composition", "name": "invalid"})),
            ));
        }
        Ok(Self {
            tool_items,
            system_text_items,
            composition: composition.clone(),
            composition_digest: computed,
            identity: identity(plan)?,
            compaction,
            interactive,
            step_items,
            user_grants,
            readers,
            cache,
            turn_end_word,
            reply_method,
        })
    }

    fn composed_tools(&self, provider: &str) -> Tools {
        composed(&self.composition)
            .ok()
            .and_then(|mut c| c.remove(provider))
            .unwrap_or_default()
    }
}

pub(super) fn fetch_unavailable(provider: &str, reason: &str, code: Option<&str>) -> Refusal {
    let mut detail = json!({"provider": provider, "reason": reason});
    if let Some(code) = code {
        detail["provider_code"] = json!(code);
    }
    if reason == REFUSED {
        // `fetch_unavailable` alone says that asking again helps. A refusal decides that by its
        // own code, the provider's or the daemon's for a route that didn't open.
        let passes = |code: &str| {
            errors::is_retryable(code) || subc_protocol::error_codes::is_retryable_route_open(code)
        };
        detail["op"] = json!(cortexkit_role_tool_provider::ops::TOOL_CATALOG);
        detail["retryable"] = json!(code.is_some_and(passes));
    }
    Refusal::new(
        errors::FETCH_UNAVAILABLE,
        "a required plan item could not be fetched",
        Some(detail),
    )
}

/// The reason of a fetch that its provider answered with a refusal.
pub(super) const REFUSED: &str = "refused";

/// Why one fetch failed, as `(reason, provider_code)` in the fetch-plan vocabulary.
fn failure(error: OpenSessionError) -> (&'static str, Option<String>, Vec<Value>) {
    match error {
        OpenSessionError::NativePresetInvalid { .. } => {
            (REFUSED, Some("invalid_request".into()), Vec::new())
        }
        OpenSessionError::ScopeNotCarrier => {
            (REFUSED, Some("scope_not_carrier".into()), Vec::new())
        }
        OpenSessionError::NativeCatalogRefused { code, causes, .. } => {
            (REFUSED, Some(code), causes)
        }
        // The scoped fetch reports every other failure as unavailable without saying
        // whether the provider refused or never answered, so it is reported as the
        // retryable case.
        _ => ("timeout", None, Vec::new()),
    }
}

fn fetch_failure(
    provider: &str,
    (reason, code, causes): (&str, Option<String>, Vec<Value>),
) -> Refusal {
    fetch_unavailable(provider, reason, code.as_deref())
        .with_origin_causes(&json!({"causes": causes}), provider)
}

fn stale(differences: Vec<Value>) -> Refusal {
    Refusal::new(
        errors::PLAN_STALE,
        "fetched items disagree with the composition",
        Some(json!({"differences": differences})),
    )
}

/// Fetch every plan item under the session's tool route identity and scope, within
/// [`ADMISSION_DEADLINE`], and check what came back against the composition. A provider's
/// required system text item shares its tool item's request so `tool_names` can be
/// checked against the tools in the same reply. Optional text and text from a provider
/// without a tool item are fetched separately, after the tools. This function does not
/// write to the session store.
pub async fn fetch(
    plan: &PlanSpec,
    provider: &Arc<dyn Provider>,
    bind: &subc_protocol::BindIdentity,
    scope: &crate::management::SessionScope,
) -> Result<Admitted, Refusal> {
    fetch_with_refetch(plan, provider, bind, scope, &[]).await
}

pub(super) async fn fetch_with_refetch(
    plan: &PlanSpec,
    provider: &Arc<dyn Provider>,
    bind: &subc_protocol::BindIdentity,
    scope: &crate::management::SessionScope,
    refetch: &[String],
) -> Result<Admitted, Refusal> {
    let deadline = tokio::time::Instant::now() + ADMISSION_DEADLINE;
    preset_less_system_text_checked(plan, provider).await?;
    // A catalog that can't be read confirms no module, so each tool item is then refused
    // as naming an unknown one; the warning says the catalog was the cause.
    let modules: BTreeSet<String> = match provider.modules().await {
        Ok(modules) => modules.into_iter().collect(),
        Err(error) => {
            tracing::warn!(target: "runner", ?error, "the module catalog could not be read at plan admission");
            BTreeSet::new()
        }
    };
    let get = |module: String, request: CatalogRequest| {
        let provider = provider.clone();
        let scope = scope.clone();
        async move {
            match tokio::time::timeout_at(
                deadline,
                fetch_catalog(&provider, &module, bind, &scope, request),
            )
            .await
            {
                Ok(answer) => answer.map_err(|error| {
                    // The refusal names only the provider and a reason class; the
                    // underlying error goes to the log so a refused start can be traced.
                    tracing::warn!(target: "thalamus-harness.runner", module, scope = %scope.scope_ref, ?error, "a plan item's catalog fetch failed");
                    failure(error)
                }),
                Err(_) => {
                    tracing::warn!(target: "thalamus-harness.runner", module, scope = %scope.scope_ref, "a plan item's catalog fetch ran past the admission deadline");
                    Err(("timeout", None, Vec::new()))
                }
            }
        }
    };
    let mut tools: Vec<(String, Vec<String>)> = Vec::new();
    let mut tool_definitions = Vec::new();
    let mut routes = crate::native_tools::tool_routes::OfferedRoutes::new();
    let mut tool_catalogs = Vec::new();
    let mut reference_slots = super::output_refs::Catalog::new();
    let mut items = Vec::new();
    let mut absent = Vec::new();
    let mut differences = Vec::new();
    let mut offered: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut commands = Vec::new();
    let mut command_providers: BTreeMap<String, Vec<String>> = BTreeMap::new();
    // System text answered in its provider's tool fetch, by the text item's index.
    let mut combined = BTreeMap::new();
    for (index, item) in plan.tool_items.iter().enumerate() {
        if !modules.contains(&item.provider) {
            return Err(fetch_unavailable(&item.provider, "unknown_module", None));
        }
        let request =
            CatalogRequest::new(item.params.clone()).with_composition(plan.composition.clone());
        // A preset-less item stays preset-less in the request: the provider then answers
        // with its default variant (`tool-provider/v1` §3), which is also how a caller
        // learns the presets a provider serves (§4.3).
        let request = match &item.preset {
            Some(preset) => request.with_preset(preset),
            None => request,
        };
        // The provider's first not-yet-paired required text item rides this request, so
        // its `tool_names` describe the tools this same reply serves. An optional item
        // keeps its own fetch: a refusal of it must leave it absent, never sink the tools.
        let text_index = plan
            .system_text_items
            .iter()
            .enumerate()
            .find(|(index, text)| {
                text.provider == item.provider && !text.optional && !combined.contains_key(index)
            })
            .map(|(index, _)| index);
        let request = match text_index {
            Some(index) => {
                let text = &plan.system_text_items[index];
                request.with_system_text(SystemTextItem {
                    preset: text.preset.clone(),
                    params: text.params.clone(),
                })
            }
            None => request,
        };
        let asked = std::time::Instant::now();
        let fetched = get(item.provider.clone(), request.clone())
            .await
            .map_err(|error| fetch_failure(&item.provider, error))?;
        tool_catalogs.push(super::tool_discovery::Catalog {
            provider: item.provider.clone(),
            request,
            digest: fetched.catalog.catalog_digest.clone(),
        });
        for command in fetched.user_commands {
            command_providers
                .entry(command.name.clone())
                .or_default()
                .push(item.provider.clone());
            commands.push(
                cortexkit_role_llm_runner::user_commands::FrozenUserCommand {
                    provider: item.provider.clone(),
                    command,
                },
            );
        }
        let answer = fetched.catalog;
        // Which version of each tool the provider served, so a session's tool definition
        // that looks stale can be traced to the catalog answer it came from.
        let served: Value = answer
            .tools
            .iter()
            .filter_map(|tool| serde_json::to_value(tool).ok())
            .map(|tool| json!([tool["name"], tool["version"], tool["schema_digest"]]))
            .collect();
        tracing::info!(target: "thalamus-harness.runner", module = item.provider, catalog_digest = answer.catalog_digest,
            elapsed_us = u64::try_from(asked.elapsed().as_micros()).unwrap_or(u64::MAX),
            tools = %served, "a plan item's tool catalog was fetched");
        for tool in &answer.tools {
            let mut definition = serde_json::to_value(tool).map_err(|_| invalid("tools"))?;
            // The provider's mark controls admission; it is not part of the host surface.
            definition
                .as_object_mut()
                .expect("a catalog tool is an object")
                .remove("remote");
            if let Some(route) = item.routes.as_ref().filter(|route| route.offered(tool)) {
                route
                    .check_schema(&tool.input_schema, index)
                    .map_err(invalid)?;
                if !tool.input_schema.is_object()
                    || tool
                        .input_schema
                        .get("properties")
                        .is_some_and(|value| !value.is_object())
                {
                    return Err(invalid("tools"));
                }
                definition["input_schema"] = route.offer(&tool.input_schema);
                routes.insert(
                    tool.name.clone(),
                    crate::native_tools::tool_routes::OfferedRoute {
                        routes: route.clone(),
                        late_results: answer.declares(
                            cortexkit_role_tool_provider::catalog::session_capabilities::LATE_RESULTS,
                        ),
                    },
                );
            }
            tool_definitions.push(definition);
        }
        if item.output_refs {
            for tool in &answer.tools {
                reference_slots.insert(
                    tool.name.clone(),
                    tool.reference_slots
                        .iter()
                        .map(|slot| {
                            cortexkit_role_llm_runner::output_refs::ReferenceSlot::new(
                                &slot.name, &slot.kind,
                            )
                        })
                        .collect(),
                );
            }
        }
        if let Some(index) = text_index {
            combined.insert(index, answer.system_text.clone());
        }
        if let Some(got) = &answer.composition_digest {
            if *got != plan.composition_digest {
                differences.push(json!({"kind":"composition_digest","provider":item.provider,"expected":plan.composition_digest,"got":got}));
            }
        }
        let expected = plan.composed_tools(&item.provider);
        let expected_names: BTreeSet<&str> = expected.iter().map(|(n, _)| n.as_str()).collect();
        let got_names: BTreeSet<&str> = answer.tools.iter().map(|t| t.name.as_str()).collect();
        if expected_names != got_names {
            differences.push(json!({
                "kind":"tools","provider":item.provider,
                "missing": expected_names.difference(&got_names).collect::<Vec<_>>(),
                "unexpected": got_names.difference(&expected_names).collect::<Vec<_>>(),
            }));
        }
        for (name, capabilities) in &expected {
            if let Some(tool) = answer.tools.iter().find(|t| &t.name == name) {
                let mut got = tool.capabilities.clone();
                got.sort();
                got.dedup();
                if &got != capabilities {
                    differences.push(json!({"kind":"capabilities","provider":item.provider,"tool":name,"expected":capabilities,"got":got}));
                }
            }
        }
        let names: Vec<String> = answer.tools.iter().map(|t| t.name.clone()).collect();
        for name in &names {
            offered
                .entry(name.clone())
                .or_default()
                .push(item.provider.clone());
        }
        items.push(BaselineItem::new(&item.provider, &answer.catalog_digest).with_item("tools"));
        tools.push((item.provider.clone(), names));
    }
    if let Some((name, providers)) = command_providers.iter().find(|(_, p)| p.len() > 1) {
        return Err(Refusal::new(
            errors::USER_COMMAND_COLLISION,
            "plan providers declare the same user command",
            Some(json!({"name":name,"providers":providers})),
        ));
    }
    if let Some((name, providers)) = offered.iter().find(|(_, p)| p.len() > 1) {
        return Err(Refusal::new(
            errors::TOOL_NAME_COLLISION,
            "plan tools share a model-facing name",
            Some(json!({"name": name, "providers": providers})),
        ));
    }
    if !differences.is_empty() {
        return Err(stale(differences));
    }
    let mut texts = Vec::new();
    // Each fetched system-text answer's provider and rich UI stamp, in plan order.
    let mut stamps = Vec::new();
    let mut rich_ui_answers = Vec::new();
    for (index, item) in plan.system_text_items.iter().enumerate() {
        let system_text = match combined.remove(&index) {
            Some(system_text) => system_text,
            None => {
                let request = CatalogRequest::new(Map::new())
                    .with_composition(plan.composition.clone())
                    .with_system_text(SystemTextItem {
                        // The plan item's own preset, straight through: absent stays absent.
                        preset: item.preset.clone(),
                        params: item.params.clone(),
                    });
                let answer = if modules.contains(&item.provider) {
                    get(item.provider.clone(), request).await
                } else {
                    Err(("unknown_module", None, Vec::new()))
                };
                match answer {
                    Ok(answer) => answer.catalog.system_text,
                    Err((reason, code, _))
                        if item.optional && !refetch.contains(&item.provider) =>
                    {
                        // Keep the identity but no text digest: an absent answer cannot
                        // prove that its text matches the currently applied answer.
                        rich_ui_answers.push(super::rich_ui::Answer::new(item, None, None));
                        absent.push(AbsentItem {
                            provider: item.provider.clone(),
                            kind: "system_text".into(),
                            reason: reason.into(),
                            provider_code: code,
                        });
                        continue;
                    }
                    Err(error) => return Err(fetch_failure(&item.provider, error)),
                }
            }
        };
        let Some(text) = &system_text else {
            return Err(fetch_unavailable(
                &item.provider,
                REFUSED,
                Some("system_text_missing"),
            ));
        };
        stamps.push((
            item.provider.clone(),
            super::rich_ui::of_answer(text.rich_ui.as_ref()),
        ));
        rich_ui_answers.push(super::rich_ui::Answer::new(
            item,
            text.text.as_deref(),
            super::rich_ui::of_answer(text.rich_ui.as_ref()),
        ));
        if let Some(got) = &text.composition_digest {
            if *got != plan.composition_digest {
                differences.push(json!({"kind":"composition_digest","provider":item.provider,"expected":plan.composition_digest,"got":got}));
            }
        }
        if let Some(body) = &text.text {
            let fetched: BTreeSet<&str> = tools
                .iter()
                .filter(|(p, _)| *p == item.provider)
                .flat_map(|(_, names)| names.iter().map(String::as_str))
                .collect();
            let named: BTreeSet<&str> = text
                .tool_names
                .iter()
                .flatten()
                .map(String::as_str)
                .collect();
            if text.tool_names.is_none() || fetched != named {
                differences.push(json!({
                    "kind":"text_tool_names","provider":item.provider,
                    "missing": fetched.difference(&named).collect::<Vec<_>>(),
                    "unexpected": named.difference(&fetched).collect::<Vec<_>>(),
                }));
            }
            if !body.is_empty() {
                texts.push(body.clone());
            }
        }
        items.push(
            BaselineItem::new(&item.provider, &text.item_digest)
                .with_item("system_text")
                .with_preflight_digest(&text.preflight_digest),
        );
    }
    if !differences.is_empty() {
        return Err(stale(differences));
    }
    // A run carries one stamp, so admission refuses a plan whose fetched system-text
    // answers declare different stamps as stale; the caller composes a new plan.
    let rich_ui = cortexkit_role_llm_runner::rich_ui::plan_stamp(
        stamps
            .iter()
            .map(|(provider, stamp)| (provider.as_str(), stamp.as_ref())),
    )
    .map_err(|conflict| {
        Refusal::new(
            conflict.code(),
            "fetched system-text answers declare different rich UI stamps",
            Some(conflict.detail()),
        )
    })?;
    let tool_names = tools.iter().flat_map(|(_, n)| n.clone()).collect();
    let mut baseline =
        Baseline::new(items, &plan.composition_digest, tool_names).with_absent_items(absent);
    if plan.interactive {
        baseline.user_commands = commands;
    }
    Ok(Admitted {
        reference_slots,
        tool_catalogs,
        system: (!texts.is_empty()).then(|| texts.join(SYSTEM_JOIN)),
        selections: plan
            .tool_items
            .iter()
            .map(|item| Selection {
                // A preset-less tool item reaches its provider with no preset, and the host
                // registers the tool that way: an empty or default preset would be a preset
                // the plan never named.
                preset: item.preset.clone(),
                params: Some(item.params.clone()),
                allow: Allow::All(All::All),
                module_id: item.provider.clone(),
            })
            .collect(),
        tools,
        tools_digest: composition_digest(&Value::Array(tool_definitions.clone()))
            .map_err(|_| invalid("tools"))?,
        tool_definitions,
        routes,
        baseline,
        rich_ui,
        rich_ui_answers,
    })
}
