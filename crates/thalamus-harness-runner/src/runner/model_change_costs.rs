//! Costs of changing a session's selected model, without starting or asking its host.

use super::{
    effort_catalog::ChangeFacts, model_unavailable::ModelUnavailable, plan_notes::RequestSelection,
    *,
};
use crate::management::OpenModel;
use crate::neutral::rides::selection_change;
use cortexkit_role_compaction::{ride::RideCause, setup::ModelRef};
use cortexkit_role_llm_runner::baseline::Baseline;
use cortexkit_role_llm_runner::head_selection::{
    model_cost_codes::*, ModelChangeCosts, ModelChangeCostsRequest, ModelCost, PlanModel,
};
use rusqlite::{params, OptionalExtension};
use sha2::{Digest, Sha256};

pub(super) use cortexkit_role_llm_runner::capabilities::MID_RUN_MODEL as GROUP;
pub(super) use cortexkit_role_llm_runner::ops::SESSION_MODEL_CHANGE_COSTS as OP;

const MAX_ENTRIES: usize = 512;

#[cfg(test)]
pub(super) mod tests;

struct RequestWindow {
    first: u64,
    dropped: std::collections::BTreeSet<String>,
    edited: std::collections::BTreeSet<String>,
}

impl RequestWindow {
    fn read(tx: &store::Tx<'_>, session: &SessionRecord) -> rusqlite::Result<Self> {
        use cortexkit_role_compaction::view::{EditOp, View};
        let first = tx.window_first(&session.lineage)?;
        let raw: Option<String> = tx.tx.query_row(
        "SELECT json_extract(views,'$.applied') FROM runner_compaction_session WHERE session_ref=?1",
        [tx.session_ref], |row| row.get::<_, Option<String>>(0),
    ).optional()?.flatten();
        let view: Option<View> = raw.as_deref().map(decode_index).transpose()?;
        let mut window = Self {
            first,
            dropped: Default::default(),
            edited: Default::default(),
        };
        if let Some(view) = view {
            for edit in view.edits {
                match edit.op {
                    EditOp::Cut { through } => {
                        if let Some(ordinal) = tx.entry_ordinal(&session.lineage, &through)? {
                            window.first = window.first.max(ordinal.saturating_add(1));
                        }
                    }
                    EditOp::Drop { mid, part: None } => {
                        window.dropped.insert(mid);
                    }
                    EditOp::Drop { mid, .. } | EditOp::Replace { mid, .. } => {
                        window.edited.insert(mid);
                    }
                    _ => {}
                }
            }
        }
        Ok(window)
    }
}

fn input_limit(
    facts: Option<&ChangeFacts>,
    routed: Option<run_params::RoutedLimits>,
    cap: Option<u64>,
) -> Option<u64> {
    let context = routed
        .and_then(|r| r.context_tokens)
        .or_else(|| facts?.context);
    let reserve = routed.and_then(|r| r.exact_output(cap)).or_else(|| {
        let output = facts?.output?;
        Some(compaction::output_reserve(
            context?,
            cap.map_or(output, |cap| cap.min(output)),
        ))
    });
    let usable = context
        .zip(reserve)
        .map(|(context, reserve)| context.saturating_sub(reserve));
    match (usable, facts.and_then(|facts| facts.input)) {
        (Some(usable), Some(input)) => Some(usable.min(input)),
        (a, b) => a.or(b),
    }
}

fn decode_index<T: serde::de::DeserializeOwned>(raw: &str) -> rusqlite::Result<T> {
    serde_json::from_str(raw).map_err(|why| rusqlite::Error::ToSqlConversionFailure(Box::new(why)))
}

struct IndexedEntry {
    ordinal: u64,
    mid: String,
    assistant: bool,
    run: Option<String>,
}

struct Tail(Vec<IndexedEntry>);

impl Tail {
    fn read(tx: &store::Tx<'_>, lineage: &str) -> rusqlite::Result<Self> {
        use crate::sqlite_integer::read_u64;
        // The ordinal key can seek directly to the end of the line. In particular, do
        // not select only assistants in SQL: a long tool loop could scan far past the bound.
        let rows = tx
            .tx
            .prepare_cached(
                "SELECT ordinal, mid, role='assistant' AND origin='host', run_id
             FROM harness_runner_entry WHERE session_ref=?1 AND lineage=?2
             ORDER BY ordinal DESC LIMIT ?3",
            )?
            .query_map(
                params![tx.session_ref, lineage, MAX_ENTRIES as i64],
                |row| {
                    Ok(IndexedEntry {
                        ordinal: read_u64(row, 0)?,
                        mid: row.get(1)?,
                        assistant: row.get(2)?,
                        run: row.get(3)?,
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(Self(rows))
    }

    fn omits(&self, first: u64) -> bool {
        self.0.len() == MAX_ENTRIES && self.0.last().is_some_and(|entry| entry.ordinal > first)
    }

    fn prompt_tokens(&self, tx: &store::Tx<'_>, lineage: &str) -> rusqlite::Result<Option<u64>> {
        let mut seen = std::collections::BTreeSet::new();
        let mut newest = None;
        for id in self
            .0
            .iter()
            .filter(|entry| entry.assistant)
            .filter_map(|entry| entry.run.as_deref())
        {
            if !seen.insert(id) {
                continue;
            }
            let Some(facts) = tx.run_facts(lineage, id)? else {
                continue;
            };
            let latest = facts
                .last_main_prompt
                .map(|prompt| (prompt.ordinal, prompt.tokens()))
                .or_else(|| {
                    facts
                        .final_assistant
                        .filter(|_| facts.completed_steps > 0)
                        .map(|ordinal| (ordinal, None))
                });
            if let Some((ordinal, tokens)) = latest {
                if newest.is_none_or(|(newest, _)| ordinal > newest) {
                    newest = Some((ordinal, tokens));
                }
            }
        }
        Ok(newest.and_then(|(_, tokens)| tokens))
    }

    fn reasoning(
        &self,
        runner: &Runner,
        tx: &store::Tx<'_>,
        model: &ModelRef,
        active: Option<&RunRecord>,
        (window, floor): (&RequestWindow, u64),
    ) -> rusqlite::Result<(bool, bool, bool)> {
        let first = window.first.max(floor.saturating_add(1));
        let mut previous = BTreeMap::new();
        let mut reasoning = false;
        let mut turn = false;
        let mut unknown = self.omits(first);
        for entry in self
            .0
            .iter()
            .take_while(|entry| entry.ordinal >= first)
            .filter(|entry| entry.assistant && !window.dropped.contains(&entry.mid))
        {
            let Some(id) = entry.run.as_deref() else {
                unknown = true;
                continue;
            };
            let here = active.filter(|run| run.run_id == id);
            let model_of_reply = if let Some(run) = here {
                run.model.as_ref().map(|reply| {
                    runner.served_provider(&reply.provider) == model.provider
                        && reply.model == model.model
                })
            } else if let Some(matches) = previous.get(id) {
                *matches
            } else {
                let matches = tx
                    .run_summary::<RunRecord>(id)?
                    .and_then(|run| run.model)
                    .map(|reply| {
                        runner.served_provider(&reply.provider) == model.provider
                            && reply.model == model.model
                    });
                previous.insert(id, matches);
                matches
            };
            match model_of_reply {
                Some(true) => {
                    reasoning = true;
                    turn |= here.is_some();
                }
                Some(false) => {}
                None => unknown = true,
            }
            if reasoning && (turn || active.is_none()) {
                break;
            }
        }
        // The row bound deliberately errs on the side of saying preserved reasoning
        // may be lost on a model that signs it. It cannot prove a loss in this turn.
        Ok((reasoning || self.omits(first), turn, unknown))
    }

    fn media(
        &self,
        tx: &store::Tx<'_>,
        session: &SessionRecord,
        window: &RequestWindow,
    ) -> rusqlite::Result<Option<Vec<Media>>> {
        use crate::sqlite_integer::{read_optional_u64, read_u64, sql_i64};
        if self.omits(window.first) || session.history_intake_open {
            return Ok(None);
        }
        let mut descriptors = tx.tx.prepare_cached(
            "SELECT payloads FROM harness_runner_entry_media WHERE session_ref=?1 AND lineage=?2 AND ordinal=?3",
        )?;
        let mut pictures = tx.tx.prepare_cached(
            "SELECT mime,size,width,height FROM harness_runner_step_picture WHERE session_ref=?1 AND mid=?2 ORDER BY place",
        )?;
        let mut found = Vec::new();
        for entry in
            self.0.iter().rev().filter(|entry| {
                entry.ordinal >= window.first && !window.dropped.contains(&entry.mid)
            })
        {
            let before = found.len();
            let raw: Option<String> = descriptors
                .query_row(
                    params![tx.session_ref, session.lineage, sql_i64(entry.ordinal)?],
                    |row| row.get(0),
                )
                .optional()?;
            if session.harness == host::ANTIGRAVITY {
                for media in pictures.query_map(params![tx.session_ref, entry.mid], |row| {
                    Ok(Media {
                        mime: row.get(0)?,
                        size: read_u64(row, 1)?,
                        edge: edge(read_optional_u64(row, 2)?, read_optional_u64(row, 3)?),
                    })
                })? {
                    found.push(media?);
                }
            } else {
                let Some(raw) = raw else { return Ok(None) };
                for payload in decode_index::<Vec<descriptor::Payload>>(&raw)? {
                    if let descriptor::Reference::MediaRef {
                        mime,
                        byte_size,
                        width,
                        height,
                        ..
                    } = payload.reference
                    {
                        found.push(Media {
                            mime,
                            size: byte_size,
                            edge: edge(width, height),
                        });
                    }
                }
            }
            // Part edits can remove indexed media, and their native part names aren't
            // interchangeable with descriptor pointers. The remaining count is unknown.
            if found.len() != before && window.edited.contains(&entry.mid) {
                return Ok(None);
            }
        }
        Ok(Some(found))
    }
}

struct Media {
    mime: String,
    size: u64,
    edge: Option<u64>,
}

fn edge(width: Option<u64>, height: Option<u64>) -> Option<u64> {
    width.zip(height).map(|(width, height)| width.max(height))
}

fn media_losses(media: &[Media], facts: Option<&ChangeFacts>) -> Option<(usize, usize)> {
    use cortexkit_role_compaction::media::MediaKind;
    if media.is_empty() {
        return Some((0, 0));
    }
    let facts = facts?;
    let modalities = facts.modalities.as_ref()?;
    let mut losses = (0, 0);
    let mut eligible = Vec::new();
    let add_loss = |losses: &mut (usize, usize), kind| match kind {
        MediaKind::Image => losses.0 += 1,
        _ => losses.1 += 1,
    };
    let kinds = facts
        .media
        .request
        .as_ref()
        .and_then(|limits| limits.count.as_ref())
        .and_then(|count| count.kinds.as_ref());
    for item in media {
        let image = item.mime.starts_with("image/");
        let kind = if image {
            MediaKind::Image
        } else {
            MediaKind::Document
        };
        let takes = modalities.iter().any(|mode| match mode.as_str() {
            "image" => image,
            "pdf" => item.mime == "application/pdf",
            "document" | "file" => !image,
            _ => false,
        });
        if !takes || (image && rejects_image(item, &facts.media)) {
            add_loss(&mut losses, kind);
        } else if kinds.is_none_or(|kinds| kinds.contains(&kind)) {
            eligible.push(kind);
        }
    }
    if let Some(max) = facts.counted_media_max {
        let excess = (eligible.len() as u64).saturating_sub(max) as usize;
        for kind in eligible.into_iter().take(excess) {
            add_loss(&mut losses, kind);
        }
    }
    Some(losses)
}

fn rejects_image(item: &Media, facts: &effort_catalog::MediaFacts) -> bool {
    fn format(name: &str) -> String {
        let name = name.to_ascii_lowercase();
        match name.strip_prefix("image/").unwrap_or(&name) {
            "jpg" => "jpeg".to_owned(),
            name => name.to_owned(),
        }
    }
    facts.image_bytes.is_some_and(|bytes| item.size > bytes)
        || item
            .edge
            .zip(facts.image_long_edge_px)
            .is_some_and(|(edge, max)| edge > max)
        || facts.image_formats.as_ref().is_some_and(|formats| {
            !formats
                .iter()
                .any(|value| format(value) == format(&item.mime))
        })
}

/// Bind consent to both the run and its selection, independent of later plan refreshes.
pub(super) fn model_basis_of(run_id: &str, selection: &PlanModel) -> String {
    let fields = (
        run_id,
        &selection.provider,
        &selection.model,
        &selection.variant,
        selection.service_tier.unwrap_or_default(),
    );
    let encoded = serde_json::to_vec(&fields).expect("run selection encodes as JSON");
    format!("{:x}", Sha256::digest(encoded))
}

// Used by refresh when model changes are applied to a running run.
#[allow(dead_code, reason = "the model-change refresh uses this check")]
pub(super) fn model_basis_matches(basis: &str, run_id: &str, selection: &PlanModel) -> bool {
    model_basis_of(run_id, selection) == basis
}

/// Names a run's chosen model, effort and speed, whichever run it is.
pub(super) fn choice_of(run: &RunRecord) -> Option<String> {
    let model = run.model.as_ref()?;
    let chosen = plan_model(
        &model.provider,
        &model.model,
        model.variant.clone(),
        // The speed that was asked for: the one an account granted can differ from it, and
        // becomes known only once the account has answered.
        run.requested_tier,
    );
    Some(model_basis_of("", &chosen))
}

pub(super) fn run_selection(run: &RunRecord) -> Option<PlanModel> {
    let model = run.model.as_ref()?;
    Some(plan_model(
        &model.provider,
        &model.model,
        model.variant.clone(),
        run.applied_tier.unwrap_or(run.requested_tier),
    ))
}

fn plan_model(
    provider: &str,
    id: &str,
    variant: Option<String>,
    tier: service_tier::ServiceTier,
) -> PlanModel {
    let mut model = PlanModel::new(provider, id);
    model.variant = variant;
    model.service_tier = (!tier.is_standard()).then_some(tier);
    model
}

fn session_selection(session: &SessionRecord) -> Option<PlanModel> {
    if let Some(choice) = &session.head_selection.current {
        return Some(plan_model(
            &choice.provider,
            &choice.model,
            choice.variant.clone(),
            choice.service_tier,
        ));
    }
    let model = session
        .host_model
        .as_ref()
        .or(session.launch.model.as_ref())?;
    let variant = session
        .launch
        .model
        .as_ref()
        .filter(|launch| *launch == model)
        .and(session.launch.variant.clone());
    Some(plan_model(
        &model.provider,
        &model.id,
        variant,
        Default::default(),
    ))
}

fn selection(runner: &Runner, harness: &str, picked: &PlanModel) -> RequestSelection {
    let mut model = ModelRef::new(
        runner.served_provider(&picked.provider),
        picked.model.clone(),
    );
    model.variant = picked.variant.clone();
    model.service_tier = picked
        .service_tier
        .and_then(|tier| service_tier::provider_value(tier, &model.provider))
        .map(str::to_owned);
    RequestSelection::new(harness, model, None)
}

pub(super) fn follows_session(tx: &store::Tx<'_>, run: &RunRecord) -> rusqlite::Result<bool> {
    if run.route_decision_id.is_some() {
        return Ok(false);
    }
    Ok(tx.send::<SendRecord>(&run.send_id)?.is_none_or(|send| {
        // A selected retry pins the model at hand-over, not for the life of its turn.
        send.route_decision_id.is_none()
            && (super::selected_turn::tagged(&send) || !send.fields.contains_key("model"))
            && !["account_route", "route_decision_id"]
                .iter()
                .any(|field| send.fields.contains_key(*field))
    }))
}

#[derive(Default)]
struct Costs {
    shared: Vec<ModelCost>,
    step_only: Vec<ModelCost>,
    unknown: bool,
}

impl Costs {
    fn add(&mut self, code: &str, values: Option<Value>) {
        let mut cost = ModelCost::new(code);
        if let Some(Value::Object(values)) = values {
            cost = cost.with_values(values);
        }
        self.shared.push(cost);
    }

    fn unavailable(&mut self, why: ModelUnavailable, route: &OpenModel) {
        let provider = provider_names::fleet_provider(&route.provider);
        if let Some(cause) = why.cause(provider, &route.id) {
            self.add(
                UNAVAILABLE,
                Some(json!({"causes": [cause.cause().to_json_value()]})),
            );
        } else {
            self.unknown = true;
        }
    }

    fn reply(self, model: &PlanModel, current: &PlanModel, following: Option<&RunRecord>) -> Value {
        let next_step: Vec<_> = self.shared.iter().cloned().chain(self.step_only).collect();
        let mut reply =
            ModelChangeCosts::new(current.clone(), model.clone(), next_step, self.shared);
        if let Some(run) = following {
            reply = reply.with_running_run(
                &run.run_id,
                model_basis_of(&run.run_id, current),
                self.unknown,
            );
        }
        json!(reply)
    }
}

impl Runner {
    pub fn set_mid_run_model(&self, on: bool) {
        self.mid_run_model
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    pub(super) fn takes_mid_run_model(&self) -> bool {
        self.mid_run_model
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether a running turn on `harness` can take another model.
    pub(super) fn declares_mid_run_model(&self, harness: &str) -> bool {
        self.takes_mid_run_model()
            && self
                .hosts
                .get(harness)
                .is_some_and(|host| host.takes_run_model_offers())
    }

    /// Say in a session's baseline that its running turn can take another model. This is said
    /// at each read and never stored: a build from before it doesn't know the member, and would
    /// go on promising what it refuses.
    pub(super) fn say_mid_run_model(&self, harness: &str, baseline: &mut Baseline) {
        if self.declares_mid_run_model(harness) {
            baseline
                .session_capabilities
                .insert(GROUP.into(), Value::Bool(true));
        }
    }

    pub(super) fn model_change_costs(
        &self,
        binding: &Binding,
        params: &Map<String, Value>,
    ) -> Result<Value, Refusal> {
        if let Some(field) = params.keys().find(|field| field.as_str() != "model") {
            return Err(Refusal::invalid(field));
        }
        let request: ModelChangeCostsRequest =
            serde_json::from_value(Value::Object(params.clone()))
                .map_err(|_| Refusal::invalid("model"))?;
        let mut picked = request.model;
        if picked.provider.trim().is_empty()
            || picked.model.trim().is_empty()
            || picked
                .variant
                .as_ref()
                .is_some_and(|variant| variant.trim().is_empty())
        {
            return Err(Refusal::invalid("model"));
        }
        self.admit_session(binding, OP)?;
        let reference = binding.session_ref()?;
        let Some(session) =
            recovery_reads::LOCAL_BODIES.sync_scope((), || self.readable_snapshot(&reference))?
        else {
            return Err(Refusal::not_owner(None));
        };
        if !session.owner.admits(binding) {
            return Err(Refusal::not_owner(Some(&session.owner)));
        }
        let facts = self.cached_change_facts(&picked.provider, &picked.model);
        let mut costs = Costs::default();
        self.costs_model(&session, &mut picked, facts.as_deref(), &mut costs);
        self.store.snapshot(&reference, |tx| {
            let Some(stored) = tx.session::<SessionRecord>()? else {
                return Ok(Err(Refusal::not_owner(None)));
            };
            if !stored.owner.admits(binding) {
                return Ok(Err(Refusal::not_owner(Some(&stored.owner))));
            }
            self.project_model_costs(tx, &stored, &picked, facts.as_deref(), costs)
        })?
    }

    fn costs_model(
        &self,
        session: &SessionRecord,
        picked: &mut PlanModel,
        facts: Option<&ChangeFacts>,
        costs: &mut Costs,
    ) {
        let route = OpenModel {
            provider: picked.provider.clone(),
            id: picked.model.clone(),
        };
        let host = self.host_for(session).ok();
        let offered = host.is_some_and(|host| host.offers_model(&route));
        let mut unavailable = host.is_some_and(|host| !host.serves_provider(&route.provider))
            || self
                .serves
                .lacks(&session.harness, &route.provider, &route.id)
                && !offered;
        if let Some(variant) = picked.variant.as_ref() {
            let rejected = host.is_some_and(|host| !host.selects_variant(&route, variant));
            let missing = facts
                .and_then(|facts| facts.efforts.as_ref())
                .is_some_and(|efforts| !efforts.contains(variant));
            if rejected || (missing && session.harness == host::PI && variant != "off") {
                unavailable = true;
            } else if missing && session.harness == host::OPENCODE2 && variant != "default" {
                if let Some(default) = facts.and_then(|facts| facts.default_effort.as_ref()) {
                    costs.add(
                        EFFORT_REPLACED,
                        Some(json!({"from": variant, "to": default})),
                    );
                    picked.variant = Some(default.clone());
                } else {
                    costs.unknown = true;
                }
            }
        }
        if unavailable {
            costs.unavailable(ModelUnavailable::Unknown, &route);
        }
    }

    fn recently_refused_sign_in(
        &self,
        tx: &store::Tx<'_>,
        session: &SessionRecord,
        picked: &PlanModel,
    ) -> rusqlite::Result<Option<ModelUnavailable>> {
        use cortexkit_role_llm_runner::run::RunReason;
        if !self.takes_plan_waits() {
            return Ok(None);
        }
        // A new vault listing clears scheduled looks. Don't repeat an old refusal
        // while the runner is waiting to check that listing, or after a restart.
        let Some((id, due)) = self.plan_looks.scheduled(tx.session_ref) else {
            return Ok(None);
        };
        if self.now() >= due {
            return Ok(None);
        }
        let Some(send) = tx.send::<SendRecord>(&id)?.filter(|send| {
            send.state == SendState::Accepted
                && send.lineage == session.lineage
                && send.delivered.is_none()
        }) else {
            return Ok(None);
        };
        let Some(wait) = send
            .send_awaits
            .as_ref()
            .filter(|wait| wait.reason == Some(RunReason::AuthRequired))
        else {
            return Ok(None);
        };
        if send::starting_model(session, send.model.as_ref()).is_some_and(|model| {
            provider_names::fleet_provider(&model.provider)
                == provider_names::fleet_provider(&picked.provider)
                && model.model == picked.model
        }) {
            let on = wait.person.as_ref().and_then(|person| person.on.clone());
            return Ok(Some(ModelUnavailable::SignInEnded { on }));
        }
        Ok(None)
    }

    fn project_model_costs(
        &self,
        tx: &store::Tx<'_>,
        session: &SessionRecord,
        picked: &PlanModel,
        facts: Option<&ChangeFacts>,
        mut costs: Costs,
    ) -> rusqlite::Result<Result<Value, Refusal>> {
        let active = self.admitted_run_in(tx)?;
        let Some(current) = active
            .as_ref()
            .and_then(run_selection)
            .or_else(|| session_selection(session))
        else {
            return Ok(Err(Refusal::transient(
                "the session's current selection is unknown",
            )));
        };
        let following = match active.as_ref() {
            Some(run) if run_selection(run).is_some() && follows_session(tx, run)? => Some(run),
            _ => None,
        };
        let mark = session.change.last_request.as_ref();
        let previous = self.newest_request_selection(tx, session)?;
        let next = selection(self, &session.harness, picked);
        let current_request = selection(self, &session.harness, &current);
        let baseline = previous.as_ref().unwrap_or(&current_request);
        if costs.shared.is_empty()
            && selection_change(&baseline.model, &next.model, None, Some(false)).is_none()
        {
            return Ok(Ok(Costs::default().reply(picked, &current, following)));
        }
        if let Some(why) = self.recently_refused_sign_in(tx, session, picked)? {
            costs.shared.retain(|cost| cost.code != UNAVAILABLE);
            costs.unavailable(
                why,
                &OpenModel {
                    provider: picked.provider.clone(),
                    id: picked.model.clone(),
                },
            );
        }
        let keeps_cache = active
            .as_ref()
            .and_then(|run| run.effort_change_cache)
            .or_else(|| facts.and_then(|facts| facts.keeps_cache));
        let cause = selection_change(
            &baseline.model,
            &next.model,
            baseline.thinking.zip(next.thinking),
            keeps_cache,
        );
        if cause.is_some() && previous.is_none() {
            // A never-used selection has no previously cached prompt prefix. A legacy request without its
            // selection cannot prove an effort-only change keeps the prefix.
            costs.unknown |= mark.is_some() || session.history_intake_open;
        }
        if let Some(cause) = cause.filter(|_| previous.is_some()) {
            let tail = Tail::read(tx, &session.lineage)?;
            let tokens = tail.prompt_tokens(tx, &session.lineage)?;
            costs.add(
                CACHE_LOST,
                tokens.map(|tokens| json!({"tokens_at_most": tokens})),
            );
            if cause == RideCause::ModelChange {
                let window = RequestWindow::read(tx, session)?;
                self.model_history_costs(
                    tx,
                    session,
                    &mut costs,
                    &tail,
                    &baseline.model,
                    (&window, active.as_ref()),
                )?;
                let routed = active
                    .as_ref()
                    .filter(|run| {
                        run.model.as_ref().is_some_and(|model| {
                            self.served_provider(&model.provider) == next.model.provider
                                && model.model == next.model.model
                        })
                    })
                    .and_then(|run| run.routed_limits);
                match (
                    tokens,
                    input_limit(
                        facts,
                        routed,
                        run_params::of_session(&session.frozen).max_output_tokens,
                    ),
                ) {
                    (Some(tokens), Some(limit)) if tokens > limit => {
                        costs.add(
                            TOO_LONG,
                            Some(json!({"tokens": tokens, "limit_tokens": limit})),
                        );
                    }
                    (Some(_), Some(_)) => {}
                    _ => costs.unknown = true,
                }
                if let Some(media) = tail.media(tx, session, &window)? {
                    match media_losses(&media, facts) {
                        Some((0, 0)) => {}
                        Some((pictures, documents)) => costs.add(
                            ATTACHMENTS_UNREADABLE,
                            Some(json!({"pictures": pictures, "documents": documents})),
                        ),
                        None => costs.unknown = true,
                    }
                } else {
                    costs.unknown = true;
                }
            }
        }
        Ok(Ok(costs.reply(picked, &current, following)))
    }

    fn newest_request_selection(
        &self,
        tx: &store::Tx<'_>,
        session: &SessionRecord,
    ) -> rusqlite::Result<Option<RequestSelection>> {
        let Some(mark) = &session.change.last_request else {
            return Ok(None);
        };
        if let Some(selection) = &mark.selection {
            return Ok(Some(selection.clone()));
        }
        let route = mark
            .route
            .as_deref()
            .and_then(|route| route.split_once('/'));
        if let Some(id) = &mark.run_id {
            if let Some(model) = tx
                .run_summary::<RunRecord>(id)?
                .as_ref()
                .and_then(run_selection)
                .filter(|model| {
                    route.is_none_or(|(provider, id)| {
                        self.served_provider(provider) == self.served_provider(&model.provider)
                            && id == model.model
                    })
                })
            {
                return Ok(Some(selection(self, &session.harness, &model)));
            }
        }
        Ok(route.map(|(provider, id)| RequestSelection {
            model: ModelRef::new(self.served_provider(provider), id),
            thinking: None,
        }))
    }

    fn model_history_costs(
        &self,
        tx: &store::Tx<'_>,
        session: &SessionRecord,
        costs: &mut Costs,
        tail: &Tail,
        baseline: &ModelRef,
        (window, active): (&RequestWindow, Option<&RunRecord>),
    ) -> rusqlite::Result<()> {
        let preserved = session
            .serving_facts_for(&baseline.provider, &baseline.model)
            .and_then(|facts| facts.preserved_reasoning)
            .or_else(|| self.cached_preserved_reasoning(&baseline.provider, &baseline.model));
        if signed_floor::binds(Some(&baseline.model), preserved) {
            let floor = tx
                .signed_floor()?
                .filter(|floor| floor.strips(Some(&baseline.model)));
            let floor = floor
                .map(|floor| tx.entry_ordinal(&session.lineage, &floor.through_mid))
                .transpose()?
                .flatten()
                .unwrap_or(0);
            let (reasoning, turn, unknown) =
                tail.reasoning(self, tx, baseline, active, (window, floor))?;
            if reasoning {
                costs.add(REASONING_LOST, None);
            }
            if turn {
                costs.step_only.push(ModelCost::new(TURN_REASONING_LOST));
            }
            costs.unknown |= unknown;
        }
        Ok(())
    }
}
