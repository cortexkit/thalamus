//! `session.plan_view`: the session's applied plan as the plan built it (its system
//! text and the tools it offers the model), the newer plan waiting to apply, and the
//! newest model request handed over under the plan in force.
//!
//! It reads only local state: it writes nothing and contacts no host process or
//! provider. A member the runner can't state truthfully is left out where the
//! contract allows it (per-provider ranges of the system text, which only the joined
//! text of is kept; the time a plan applied, which nothing records), and the read is
//! refused where it doesn't (a tool's provider the runner can't state for the plan in
//! force).
use super::*;
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_llm_runner::plan_view::{
    NewestStep, Pending, PlanView, PlanViewRequest, System, Tool,
};

#[derive(serde::Deserialize)]
pub(super) struct PiToolOrder {
    pub(super) generation: u64,
    pub(super) names: Vec<String>,
}

impl Runner {
    /// Pi reports the order it read back after installing its plan. A fresh open
    /// without a report invalidates the previous process's order for that generation.
    pub async fn report_pi_tool_order(
        &self,
        session_ref: &str,
        report: &Value,
        opening_generation: Option<u64>,
    ) -> Result<(), Refusal> {
        self.report_pi_order(session_ref, report, opening_generation, None)
            .await
    }

    #[cfg(any(unix, windows))]
    pub async fn report_pi_tool_order_bound(
        &self,
        session_ref: &str,
        report: &Value,
        host: &str,
    ) -> Result<(), Refusal> {
        self.report_pi_order(session_ref, report, None, Some(host))
            .await
    }

    async fn report_pi_order(
        &self,
        session_ref: &str,
        report: &Value,
        opening_generation: Option<u64>,
        host: Option<&str>,
    ) -> Result<(), Refusal> {
        let report = serde_json::from_value::<PiToolOrder>(report.clone()).ok();
        if report.is_none() && opening_generation.is_none() {
            return Ok(());
        }
        let _guard = self.lock(session_ref).await;
        let Some(session) = self.session(session_ref)? else {
            return Ok(());
        };
        if host.is_some_and(|expected| {
            session
                .host
                .as_ref()
                .is_none_or(|handle| handle.host.id.0 != expected)
        }) {
            return Ok(());
        }
        let generation = session.baseline.applied_generation;
        let mut orders = self.pi_tool_orders.lock().unwrap();
        if let Some(report) = report.filter(|report| report.generation == generation) {
            orders.insert(session_ref.to_owned(), report);
        } else if opening_generation == Some(generation) {
            orders.remove(session_ref);
        }
        Ok(())
    }

    /// The installed order reported for this generation, required by hosts that wait
    /// for an install confirmation before serving a plan view.
    pub fn installed_tool_order(
        &self,
        session_ref: &str,
        generation: u64,
    ) -> Result<Vec<String>, Refusal> {
        self.pi_tool_orders
            .lock()
            .unwrap()
            .get(session_ref)
            .filter(|order| order.generation == generation)
            .map(|order| order.names.clone())
            .ok_or_else(tool_order_unrecorded)
    }

    pub(super) async fn plan_view(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<String, Refusal> {
        serde_json::from_value::<PlanViewRequest>(params.clone())
            .map_err(|_| Refusal::invalid(first_member(params)))?;
        let session_ref = binding.session_ref()?;
        // Read observed order and the plan generation together with respect to plan
        // installation, including for readers woken by `plan_applied`.
        let guard = self.lock(&session_ref).await;
        // A session the runner has no record of has no applied plan either: the read
        // answers that rather than an empty plan, as reads of an unknown session serve
        // nothing of it.
        let session = self.readable_snapshot(&session_ref)?.ok_or_else(no_plan)?;
        if session.plan_identity.is_none() {
            return Err(no_plan());
        }
        let model = self.request_model(&session_ref, &session)?;
        let observed_order = match self.hosts.get(binding.harness()) {
            Some(host) => host.plan_view_tool_order(self, &session_ref, &session)?,
            None => None,
        };
        drop(guard);
        within_frame(&plan_view_of(
            &session,
            self.handed_request(&session_ref),
            model.as_ref(),
            observed_order.as_deref(),
        )?)
    }
}

/// `view` encoded as the reply, when the whole of it fits the daemon's frame: measured
/// as the frame carries it, inside the reply envelope, with the frame's header. The
/// reply never truncates the plan: one that wouldn't fit is refused whole.
pub fn within_frame(view: &PlanView) -> Result<String, Refusal> {
    let encoded = serde_json::to_string(view).expect("a plan view is JSON");
    let framed = crate::runner::runner_reply_body(&encoded)
        .expect("an encoded plan view is JSON")
        .len() as u64
        + super::read::FRAME_HEADER;
    if framed > super::read::FRAME_LIMIT {
        return Err(Refusal::new(
            errors::TOO_LARGE,
            "the session's plan view is larger than one reply can carry",
            None,
        ));
    }
    Ok(encoded)
}

/// The name of the first member of a request that takes none, for its refusal.
fn first_member(params: &Value) -> String {
    params
        .as_object()
        .and_then(|members| members.keys().next().cloned())
        .unwrap_or_else(|| "params".to_owned())
}

fn no_plan() -> Refusal {
    Refusal::new(errors::NO_PLAN, "the session has no applied plan", None)
}

/// The cause a reader finds on the refusal for a view the runner can't vouch for yet
/// (llm-runner §4.9): the read is served from the session's next `plan_applied` event on,
/// so a reader reads again then or when its window next opens, never on a timer.
pub(crate) const AWAITING_PLAN_APPLIED: &str = "awaiting_plan_applied";

/// The refusal for a session whose tool providers the runner can't state for the plan in
/// force ([`tool_providers`]). The read is served once a plan change is applied, which
/// records them for the plan in force. That can be hours away, so the refusal names its
/// cause: an app shows "not ready for this agent yet", not a runner that can't be
/// reached. The code stays `transient`, which is all a caller's retry rule reads.
fn providers_unrecorded() -> Refusal {
    Refusal::new(
        errors::TRANSIENT,
        "this session's tool providers were recorded for an earlier plan; the read is served after its next plan change",
        Some(serde_json::json!({ "cause": AWAITING_PLAN_APPLIED })),
    )
}

fn tool_order_unrecorded() -> Refusal {
    Refusal::new(
        errors::TRANSIENT,
        "the host has not reported the tool order for the plan in force",
        Some(serde_json::json!({ "cause": AWAITING_PLAN_APPLIED })),
    )
}

/// `session`'s plan view. `handed` is the newest model request this process handed over
/// for it.
pub fn plan_view_of(
    session: &SessionRecord,
    handed: Option<super::compaction::Handed>,
    model: Option<&ModelRef>,
    observed_order: Option<&[String]>,
) -> Result<PlanView, Refusal> {
    if session.plan_identity.is_none() {
        return Err(no_plan());
    }
    let generation = session.baseline.applied_generation;
    // The joined system text as the plan's providers built it. Which bytes came from
    // which provider isn't kept, so the view names no items.
    let system = System::new(
        session
            .launch
            .bootstrap
            .system
            .as_deref()
            .unwrap_or_default(),
    );
    let mut view = PlanView::new(
        generation,
        system,
        plan_tools(session, generation, model, observed_order)?,
    );
    if let Some(handed) = handed.filter(|handed| handed.generation == generation) {
        view = view.with_newest_step(NewestStep::new(handed.at_ms));
    }
    // The word of the plan in force only: a pending plan's word waits in its change and
    // is served once that change applies.
    if let Some(word) = &session.turn_end_word {
        view = view.with_turn_end_word(word.clone()).map_err(|member| {
            tracing::warn!(target: "runner", member, "the plan in force holds a word its view refuses");
            Refusal::transient("the session's plan view can't be served right now")
        })?;
    }
    if let Some(method) = super::reply_method::for_start(session) {
        view = view.with_reply_method(method);
    }
    if let Some(pending) = session
        .change
        .pending
        .as_ref()
        .filter(|pending| pending.generation > generation)
    {
        view = view.with_pending(pending_member(
            pending.generation,
            &told(&session.change.notes, pending.generation),
        ));
    }
    view.check().map_err(|member| {
        tracing::warn!(target: "runner", member, "a plan view failed its own check");
        Refusal::transient("the session's plan view can't be served right now")
    })?;
    Ok(view)
}

/// The plan's tools in the order the host offers them, before any login plugin or gateway. Each
/// tool counts only its offered definition, using the same model and counter as notices.
/// Counts remain estimates because the provider's tool-definition framing is not measured.
fn plan_tools(
    session: &SessionRecord,
    generation: u64,
    model: Option<&ModelRef>,
    observed_order: Option<&[String]>,
) -> Result<Vec<Tool>, Refusal> {
    let definitions = (!session.launch.no_tools)
        .then(|| session.frozen.get(super::session_change::HOST_TOOLS))
        .flatten()
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let definitions: Vec<_> = if let Some(order) = observed_order {
        let names = super::model_names::ModelNames::for_session(session);
        let order: Vec<_> = order
            .iter()
            .map(|name| names.plan_name(name).to_owned())
            .collect();
        let synthetic = cortexkit_role_llm_runner::structured_output::SUBMIT_RESULT_TOOL;
        if session.launch.private_host_paths.is_some()
            && order.iter().any(|name| name == synthetic)
            && !definitions.iter().any(|tool| tool["name"] == synthetic)
        {
            // The temporary run tool is not part of the session's applied plan.
            let plan: Vec<_> = order
                .iter()
                .filter(|name| *name != synthetic)
                .cloned()
                .collect();
            ordered_definitions(definitions, &plan)?
        } else {
            ordered_definitions(definitions, &order)?
        }
    } else {
        definitions.iter().collect()
    };
    if definitions.is_empty() {
        return Ok(Vec::new());
    }
    let providers = tool_providers(session, generation).ok_or_else(providers_unrecorded)?;
    definitions
        .iter()
        .map(|definition| {
            let name = definition["name"]
                .as_str()
                .ok_or_else(providers_unrecorded)?;
            let provider = providers
                .get(name)
                .cloned()
                .ok_or_else(providers_unrecorded)?;
            Ok(Tool::new(
                name,
                definition["description"].as_str().unwrap_or_default(),
                definition["input_schema"].clone(),
                provider,
            )
            .with_tokens(crate::neutral::session::tool_tokens(model, definition)))
        })
        .collect()
}

fn ordered_definitions<'a>(
    definitions: &'a [Value],
    names: &[String],
) -> Result<Vec<&'a Value>, Refusal> {
    let mut by_name = definitions
        .iter()
        .filter_map(|tool| Some((tool["name"].as_str()?, tool)))
        .collect::<BTreeMap<_, _>>();
    if by_name.len() != definitions.len() || names.len() != definitions.len() {
        return Err(tool_order_unrecorded());
    }
    names
        .iter()
        .map(|name| {
            by_name
                .remove(name.as_str())
                .ok_or_else(tool_order_unrecorded)
        })
        .collect()
}

/// Each offered tool's provider under the plan at `generation`, the one in force, or
/// `None` when the session holds nothing that states it for that plan. The view states a
/// provider as fact, so each source counts only where it is provably that plan's:
///
/// - The session's registrations, when they are stamped with this generation. A plan
///   change applied by this build stamps them; so does admission.
/// - Otherwise the plan's own composition, which lists every provider's tools and is
///   kept with the session's compaction item. It is the plan in force's when its digest
///   is the one that plan was applied with, which the session's baseline records. This
///   is what serves a session stored by a build that did not stamp registrations: its
///   registrations may date from admission and miss tools a later change added, while
///   its composition was replaced at every change.
///
/// A session with neither (no compaction item, and registrations from another plan)
/// has no provable answer until its next plan change.
fn tool_providers(
    session: &SessionRecord,
    generation: u64,
) -> Option<std::collections::BTreeMap<String, String>> {
    let mut providers = std::collections::BTreeMap::new();
    if session.registrations_generation == Some(generation) {
        for registration in &session.registrations {
            for name in &registration.names {
                // The first registration that lists a name runs it.
                providers
                    .entry(name.clone())
                    .or_insert_with(|| registration.module_id.clone());
            }
        }
        return Some(providers);
    }
    let composition = &session.compaction.as_ref()?.composition;
    let digest = cortexkit_role_tool_provider::catalog::composition_digest(&Value::Object(
        composition.clone(),
    ))
    .ok()?;
    if session.baseline.composition_digest.as_deref() != Some(digest.as_str()) {
        return None;
    }
    // A name two providers list has no single provider to state: it is left out, so a
    // view that offers it is refused, and one that doesn't is unaffected.
    let mut shared = Vec::new();
    for (provider, tools) in super::plan::composed(composition).ok()? {
        for (name, _) in tools {
            if providers.insert(name.clone(), provider.clone()).is_some() {
                shared.push(name);
            }
        }
    }
    for name in shared {
        providers.remove(&name);
    }
    Some(providers)
}

/// What the model was told of the pending change at `generation`: the texts of the plan
/// note the session's requests list for it, in the order the model is given them, each
/// reaching the model as a message or block of its own. Empty when no request lists a
/// note for that change.
fn told(notes: &[super::plan_notes::PlanNote], generation: u64) -> Vec<String> {
    notes
        .iter()
        .find(|note| note.generation == generation && note.lost_at_ms.is_none())
        .map(|note| note.texts.clone())
        .unwrap_or_default()
}

/// The reply's `pending` for the change at `generation`, with `texts` the model was told
/// of it, each exactly as the model got it and in that order. None means the model wasn't
/// told. An empty text tells the model nothing, so it isn't listed.
fn pending_member(generation: u64, texts: &[String]) -> Pending {
    let pending = Pending::new(generation);
    let told: Vec<String> = texts
        .iter()
        .filter(|text| !text.is_empty())
        .cloned()
        .collect();
    if told.is_empty() {
        return pending;
    }
    pending.clone().with_notes(told).unwrap_or(pending)
}
