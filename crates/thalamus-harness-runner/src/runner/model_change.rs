//! A session's chosen model and the request boundary at which a run can take it.

use cortexkit_role_llm_runner::head_selection::{ModelChange, ModelFrom as Moment, PlanModel};
use cortexkit_role_llm_runner::live::event_types::MODEL_CHANGED;
pub(super) use cortexkit_role_llm_runner::live::event_types::MODEL_CHANGE_FAILED;
use cortexkit_role_llm_runner::live::{LiveEvent, ModelChanged};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::host::RunModelOffer;
use super::model_change_costs::{follows_session, model_basis_matches, run_selection};
use super::run_params::RoutedLimits;
use super::service_tier::ServiceTier;
use super::{Refusal, RunRecord, Runner, SendRecord, SessionRecord};
use crate::routing::PlacedHold;
use std::collections::BTreeSet;
use std::sync::Mutex;
use thalamus_harness::ledger::RunModel;

mod requests;
pub use requests::{AnswerSign, Refused, RequestFailure, RunModels};

pub(super) const MODEL_FROM: &str = "model_from";
const MODEL_BASIS: &str = "model_basis";
const MODEL_CHANGE: &str = "model_change";
#[cfg(test)]
const NEXT_STEP: &str = "next_step";
#[cfg(test)]
const NEXT_RUN: &str = "next_run";

pub(super) fn is_model_change_event(event: &Value) -> bool {
    matches!(
        event["event"]["type"].as_str(),
        Some(MODEL_CHANGED | MODEL_CHANGE_FAILED)
    )
}

impl Runner {
    pub(super) fn decode_model_refresh<T>(
        &self,
        params: &Value,
        decode: impl FnOnce(&Value) -> Result<T, Refusal>,
    ) -> Result<T, Refusal> {
        if !self.takes_mid_run_model() {
            if let Some(field) = [MODEL_BASIS, MODEL_FROM]
                .into_iter()
                .find(|field| params.get(field).is_some())
            {
                return Err(Refusal::invalid(field));
            }
        }
        decode(params)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
pub(super) struct RefreshChoice {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    from: Option<Moment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    basis: Option<String>,
}

impl RefreshChoice {
    pub(super) fn is_empty(&self) -> bool {
        self.from.is_none()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct ChoiceMoment {
    from: Moment,
    since_ms: u64,
    generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failed: Option<Failure>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    keep_plan_for_next_run: bool,
}

impl ChoiceMoment {
    fn waits_to_offer(session: &SessionRecord) -> bool {
        session
            .head_selection
            .model_change
            .as_ref()
            .is_some_and(|moment| moment.from == Moment::NextStep && !moment.keep_plan_for_next_run)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub(super) struct HostOfferState {
    number: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    restore: Option<RestoreHostModel>,
}

impl HostOfferState {
    pub(super) fn is_empty(&self) -> bool {
        self.number == 0 && self.restore.is_none()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct RestoreHostModel {
    run_id: String,
    number: u64,
    selection: PlanModel,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
struct Failure {
    at_ms: u64,
    causes: Value,
}

#[derive(Debug, Default)]
pub(super) struct Flights {
    /// How many passes over a session's choice are under way, by session.
    passes: Mutex<std::collections::HashMap<String, usize>>,
    asking: Mutex<BTreeSet<(String, String)>>,
    told: Mutex<BTreeSet<(String, String)>>,
    /// By session: the run and step of a first request on a new model that has no answer yet.
    /// A session that isn't here is looked up in the store once.
    trials: Mutex<std::collections::HashMap<String, Option<requests::Trial>>>,
    /// Live frames of such a request, by session, until its first word
    /// ([`Runner::show_after_model_change`]).
    unshown: Mutex<std::collections::HashMap<String, Vec<Value>>>,
    /// The step of such a request and how often its provider was too busy for it, by session.
    busy: Mutex<std::collections::HashMap<String, (String, u32)>>,
    #[cfg(test)]
    scheduled: std::sync::atomic::AtomicU64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct OpenChange {
    generation: u64,
    offer: RunModelOffer,
    requested_tier: ServiceTier,
    question: Value,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    routing_cleanup: bool,
    stage: Stage,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum Stage {
    Asking,
    Offered {
        next: ModelFacts,
    },
    FirstRequest {
        step: Option<String>,
        previous: ModelFacts,
        previous_restart: Option<Box<super::restart::Restart>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        previous_mark: Option<Box<super::plan_notes::RequestMark>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        plan: Option<Box<StagedPlan>>,
    },
    Failed,
    Settled,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct StagedPlan {
    pub(super) pending: super::session_change::PendingPlan,
    pub(super) applied: super::session_change::MidRunRecord,
    pub(super) anchor: u64,
    pub(super) surface: Value,
}

/// A new selection starts after the last stored entry carried by its first request.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Boundary {
    after: u64,
    from: PlanModel,
    to: PlanModel,
}

impl Boundary {
    pub(super) fn selection_at(history: &[Self], ordinal: u64) -> Option<&PlanModel> {
        history
            .iter()
            .rfind(|boundary| boundary.after < ordinal)
            .map(|boundary| &boundary.to)
            .or_else(|| history.first().map(|boundary| &boundary.from))
    }

    pub(super) fn mixed_tiers(history: &[Self], applied: Option<ServiceTier>) -> bool {
        history.iter().any(|boundary| {
            [boundary.from.service_tier, boundary.to.service_tier]
                .into_iter()
                .any(|tier| tier.unwrap_or_default() != applied.unwrap_or_default())
        })
    }

    pub(super) fn tier_for_model(
        history: &[Self],
        provider: &str,
        model: &str,
    ) -> Option<ServiceTier> {
        let provider = super::provider_names::fleet_provider(provider);
        let mut tiers = history
            .iter()
            .flat_map(|boundary| [&boundary.from, &boundary.to])
            .filter(|selection| {
                super::provider_names::fleet_provider(&selection.provider) == provider
                    && selection.model == model
            })
            .map(|selection| selection.service_tier.unwrap_or_default());
        let first = tiers.next()?;
        tiers.all(|tier| tier == first).then_some(first)
    }
}

impl super::read::RunMeta {
    pub(super) fn last_answering_tier(&self) -> Option<ServiceTier> {
        match self.model_trial.as_ref().map(|trial| &trial.stage) {
            Some(TrialStage::FirstRequest { previous }) => previous.applied_tier,
            _ => self.applied_tier,
        }
    }

    pub(super) fn before_trial_model(&self) -> Option<&PlanModel> {
        match self.model_trial.as_ref().map(|trial| &trial.stage) {
            Some(TrialStage::FirstRequest { previous }) => Some(&previous.selection),
            _ => None,
        }
    }

    pub(super) fn omit_mixed_model_tiers(&self, reply: &mut Value) {
        if Boundary::mixed_tiers(&self.model_boundaries, self.last_answering_tier()) {
            if let Some(usage) = reply.get_mut("usage").and_then(Value::as_object_mut) {
                usage.remove("service_tier_applied");
                usage.remove("service_tier_served");
            }
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
pub(super) struct TrialProjection {
    stage: TrialStage,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
enum TrialStage {
    FirstRequest {
        previous: TrialPrevious,
    },
    #[serde(other)]
    Other,
}

#[derive(Clone, Debug, Deserialize)]
struct TrialPrevious {
    selection: PlanModel,
    applied_tier: Option<ServiceTier>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct ModelFacts {
    selection: PlanModel,
    requested_tier: ServiceTier,
    applied_tier: Option<ServiceTier>,
    limits: Option<RoutedLimits>,
    effort_change_cache: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    temperature: Option<super::temperature::Temperature>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    serving: Option<Box<super::effort_catalog::ServingFacts>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    budget_hold: Option<PlacedHold>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    credential: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hold_start: Option<super::spend_check::HoldStart>,
}

impl ModelFacts {
    fn of(run: &RunRecord, session: &SessionRecord) -> Option<Self> {
        Some(Self {
            selection: run_selection(run)?,
            requested_tier: run.requested_tier,
            applied_tier: run.applied_tier,
            limits: run.routed_limits,
            effort_change_cache: run.effort_change_cache,
            temperature: run.temperature,
            serving: session.serving_facts.clone(),
            budget_hold: run.budget_hold.clone(),
            credential: run
                .spend_checks
                .as_ref()
                .and_then(|checks| checks.credential_id.clone()),
            hold_start: run
                .spend_checks
                .as_ref()
                .and_then(|checks| checks.hold_start.clone()),
        })
    }

    fn install(self, run: &mut RunRecord, session: &mut SessionRecord) -> rusqlite::Result<()> {
        run.model = Some(RunModel {
            provider: self.selection.provider,
            model: self.selection.model,
            variant: self.selection.variant,
        });
        run.requested_tier = self.requested_tier;
        run.applied_tier = self.applied_tier;
        run.routed_limits = self.limits;
        run.effort_change_cache = self.effort_change_cache;
        run.temperature = self.temperature;
        session.serving_facts = self.serving;
        place_model_hold(run, self.budget_hold, self.credential.as_deref())?;
        if let Some((start, checks)) = self.hold_start.zip(run.spend_checks.as_mut()) {
            checks.hold_start = Some(start);
        }
        Ok(())
    }
}

fn place_model_hold(
    run: &mut RunRecord,
    hold: Option<PlacedHold>,
    credential: Option<&str>,
) -> rusqlite::Result<()> {
    if run.budget_hold != hold
        || (hold.is_some()
            && run
                .spend_checks
                .as_ref()
                .and_then(|checks| checks.credential_id.as_deref())
                != credential)
    {
        run.spend_checks
            .get_or_insert_with(Default::default)
            .enter_model_hold(hold.as_ref(), credential)?;
    }
    run.budget_hold = hold;
    Ok(())
}

impl OpenChange {
    pub(super) fn inactive_hold(&self) -> Option<&PlacedHold> {
        match &self.stage {
            Stage::Offered { next } => next.budget_hold.as_ref(),
            Stage::FirstRequest { previous, .. } => previous.budget_hold.as_ref(),
            Stage::Asking | Stage::Failed | Stage::Settled => None,
        }
    }

    pub(super) fn admission_for(&self, provider: &str, model: &str) -> Option<&str> {
        (matches!(self.stage, Stage::FirstRequest { .. })
            && super::provider_names::fleet_provider(&self.offer.selection.provider) == provider
            && self.offer.selection.model == model)
            .then_some(self.offer.admission_id.as_str())
    }
}

impl RunRecord {
    pub(super) fn provisional_model_step(&self) -> Option<&str> {
        match &self.model_change.as_ref()?.stage {
            Stage::FirstRequest { step, .. } => step.as_deref(),
            _ => None,
        }
    }
}

fn owe_inactive_hold(
    tx: &super::store::Tx<'_>,
    run: &RunRecord,
    hold: Option<&PlacedHold>,
) -> rusqlite::Result<()> {
    if let Some(hold) = hold.filter(|hold| {
        !run.budget_hold
            .as_ref()
            .is_some_and(|active| active.same_reservation(hold))
    }) {
        tx.owe_budget_release(hold, run.scope.as_ref())?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelRequest {
    Unchanged,
    Provisional,
    Superseded,
}

impl Runner {
    pub(super) fn kick_observed_model_change(
        &self,
        reference: &str,
        session: &SessionRecord,
        runs: &[RunRecord],
    ) {
        if !self.takes_mid_run_model() {
            return;
        }
        let wanted = session
            .head_selection
            .model_change
            .as_ref()
            .filter(|_| ChoiceMoment::waits_to_offer(session));
        if self.host_model_needs_restore(reference, session, runs)
            || runs.iter().any(|run| {
                let moment = wanted.filter(|moment| moment.run_id.as_deref() == Some(&run.run_id));
                match run.model_change.as_ref() {
                    None => moment.is_some_and(|_| {
                        self.model_change_ready(reference, session, run)
                            && run_selection(run)
                                .is_some_and(|selection| differs_from_head(session, &selection))
                    }),
                    Some(open) if matches!(open.stage, Stage::Failed) => {
                        open.routing_cleanup
                            || moment.is_some_and(|moment| moment.generation > open.generation)
                    }
                    Some(open) if matches!(open.stage, Stage::Settled) => open.routing_cleanup,
                    Some(open) if matches!(open.stage, Stage::FirstRequest { .. }) => false,
                    Some(open)
                        if moment.is_none_or(|moment| moment.generation != open.generation) =>
                    {
                        true
                    }
                    Some(open) => {
                        self.model_change_ready(reference, session, run)
                            && !self.model_change_flights.told.lock().unwrap().iter().any(
                                |(session, id)| {
                                    session == reference && id == &open.offer.admission_id
                                },
                            )
                            && !self.model_change_flights.asking.lock().unwrap().iter().any(
                                |(session, id)| {
                                    session == reference && id == &open.offer.admission_id
                                },
                            )
                    }
                }
            })
        {
            self.kick_model_change(reference);
        }
    }

    pub(super) fn kick_refreshed_model_change(&self, reference: &str, session: &SessionRecord) {
        if ChoiceMoment::waits_to_offer(session)
            || session.head_selection.model_offer.restore.is_some()
        {
            self.kick_model_change(reference);
        }
    }

    fn host_model_needs_restore(
        &self,
        reference: &str,
        session: &SessionRecord,
        runs: &[RunRecord],
    ) -> bool {
        let Some(restore) = session.head_selection.model_offer.restore.as_ref() else {
            return false;
        };
        !runs.iter().any(|run| {
            run.run_id == restore.run_id
                && run.model_change.as_ref().is_some_and(|open| {
                    open.offer.generation == restore.number
                        && match open.stage {
                            Stage::FirstRequest { .. } => true,
                            Stage::Offered { .. } => {
                                self.model_change_ready(reference, session, run)
                                    && session.head_selection.model_change.as_ref().is_some_and(
                                        |moment| {
                                            moment.from == Moment::NextStep
                                                && moment.generation == open.generation
                                        },
                                    )
                            }
                            Stage::Asking | Stage::Failed | Stage::Settled => false,
                        }
                })
        })
    }

    async fn restore_host_model(
        &self,
        reference: &str,
        session: &SessionRecord,
        restore: &RestoreHostModel,
    ) -> Result<(), Refusal> {
        self.host_for(session)?
            .take_back_run_model(
                reference,
                &restore.run_id,
                restore.number,
                &restore.selection,
            )
            .await?;
        let _guard = self.lock(reference).await;
        if let Some(mut current) = self.session(reference)? {
            if current.head_selection.model_offer.restore.as_ref() == Some(restore) {
                current.head_selection.model_offer.restore = None;
                self.store
                    .write(reference, |tx| tx.put_session(&current, self.now()))?;
            }
        }
        Ok(())
    }

    pub(super) fn kick_model_change(&self, reference: &str) {
        if !self.takes_mid_run_model() {
            return;
        }
        if let Some(runner) = self.self_ref.upgrade() {
            #[cfg(test)]
            self.model_change_flights
                .scheduled
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let reference = reference.to_owned();
            let pass = ChoicePass::begin(runner.clone(), &reference);
            tokio::spawn(async move {
                let _pass = pass;
                if let Err(error) = Box::pin(runner.offer_model_change(&reference)).await {
                    tracing::warn!(target: "runner", session_ref = reference, code = error.code,
                        "could not process the session's pending model change");
                }
            });
        }
    }

    fn model_change_ready(
        &self,
        reference: &str,
        session: &SessionRecord,
        run: &RunRecord,
    ) -> bool {
        !session.parked
            && !self
                .restart_shutdown
                .load(std::sync::atomic::Ordering::Acquire)
            && session.host.is_some()
            && session.ended_reason.is_none()
            && session.expired_at.is_none()
            && !session.hold.as_ref().is_some_and(|hold| hold.on)
            && !self.has_moving_index(reference)
            && !self.stops_everything(reference)
            && self.host_drain_phase(session).is_none()
            && !run.cancel_requested
            && !run.is_spend_paused()
    }

    /// Whether the session's choice counts from the running turn's next request and the host
    /// hasn't been told of it yet.
    fn choice_undecided(&self, reference: &str) -> bool {
        let Ok(Some(session)) = self.session(reference) else {
            return false;
        };
        if !ChoiceMoment::waits_to_offer(&session) {
            return false;
        }
        let Ok(Some(run)) = self.admitted_run(reference) else {
            return false;
        };
        let wanted = session.head_selection.model_change.as_ref();
        let told = run.model_change.as_ref().is_some_and(|open| {
            wanted.is_some_and(|moment| moment.generation == open.generation)
                && self
                    .model_change_flights
                    .told
                    .lock()
                    .unwrap()
                    .contains(&(reference.to_owned(), open.offer.admission_id.clone()))
        });
        !told
            && wanted.is_some_and(|moment| moment.run_id.as_deref() == Some(&run.run_id))
            && run_selection(&run).is_some_and(|current| differs_from_head(&session, &current))
    }

    fn change_relay(&self) -> Option<std::sync::Arc<crate::routing::Relay>> {
        self.store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    async fn offer_model_change(&self, reference: &str) -> Result<(), Refusal> {
        let guard = self.lock(reference).await;
        let Some(mut session) = self.session(reference)? else {
            self.forget_session_model_offers(reference);
            return Ok(());
        };
        let mut run = self.admitted_run(reference)?;
        if let Some(run) = &mut run {
            self.finish_settled_model_admissions(reference, run)?;
        }
        if self.host_model_needs_restore(reference, &session, run.as_slice()) {
            let restore = session
                .head_selection
                .model_offer
                .restore
                .as_ref()
                .expect("there is a host offer to restore");
            if let Some((run, open)) = run
                .as_ref()
                .and_then(|run| run.model_change.as_ref().map(|open| (run, open)))
                .filter(|(_, open)| {
                    open.offer.generation == restore.number
                        && matches!(open.stage, Stage::Offered { .. })
                })
            {
                self.discard_unstarted_offer(reference, run, open, self.change_relay().as_deref())?;
            }
            drop(guard);
            self.restore_host_model(reference, &session, restore)
                .await?;
            if ChoiceMoment::waits_to_offer(&session) {
                self.kick_model_change(reference);
            }
            return Ok(());
        }
        let Some(mut run) = run else {
            self.forget_session_model_offers(reference);
            return Ok(());
        };
        let Some(moment) = session.head_selection.model_change.as_ref() else {
            self.forget_session_model_offers(reference);
            return Ok(());
        };
        let Some(head) = session.head_selection.current.as_ref() else {
            return Ok(());
        };
        if run.model_change.as_ref().is_some_and(|change| {
            matches!(change.stage, Stage::FirstRequest { .. })
                || (matches!(change.stage, Stage::Failed) && change.generation >= moment.generation)
        }) {
            return Ok(());
        }
        let old = run.model_change.take();
        let wants_change = moment.from == Moment::NextStep
            && !moment.keep_plan_for_next_run
            && moment.run_id.as_deref() == Some(&run.run_id)
            && self.follows_head_model(reference, &session, &run)?
            && run_selection(&run).is_some_and(|current| differs_from_head(&session, &current));
        let obsolete = old
            .as_ref()
            .filter(|open| !wants_change || open.generation != moment.generation);
        if obsolete.is_some() {
            self.store.write(reference, |tx| {
                owe_inactive_hold(tx, &run, obsolete.and_then(|open| open.inactive_hold()))?;
                tx.put_run_state(&run.run_id, &run)
            })?;
        }
        let relay = self.change_relay();
        if let (Some(obsolete), Some(relay)) = (obsolete, &relay) {
            relay.release_model_admission(reference, &run.run_id, &obsolete.offer.admission_id);
        }
        if let Some(obsolete) = obsolete {
            self.forget_model_offer(reference, &obsolete.offer.admission_id);
        }
        if !wants_change || !self.model_change_ready(reference, &session, &run) {
            return Ok(());
        }
        let host = self.host_for(&session)?.clone();
        let mut open = match old.filter(|open| open.generation == moment.generation) {
            Some(open) => open,
            None => {
                let offer_number = session
                    .head_selection
                    .model_offer
                    .number
                    .checked_add(1)
                    .ok_or_else(|| Refusal::transient("model offer number overflow"))?;
                session.head_selection.model_offer.number = offer_number;
                let mut selection = PlanModel::new(&head.provider, &head.model);
                selection.variant.clone_from(&head.variant);
                let starter = self
                    .store
                    .snapshot(reference, |tx| tx.send::<SendRecord>(&run.send_id))?;
                let requested_tier = tier_for_head_choice(head, starter.as_ref());
                selection.service_tier = Some(requested_tier);
                let admission_id = uuid::Uuid::new_v4().to_string();
                let mut question = json!({
                    "admission_id": admission_id,
                    "conversation_key": reference,
                    "provider": super::provider_names::fleet_provider(&head.provider),
                    "model": head.model,
                    "card": "never",
                });
                if session.head_scope {
                    question["head_turn"] = json!(true);
                }
                if !requested_tier.is_standard() {
                    question["service_tier"] = json!(requested_tier);
                }
                // The new model reads the whole chat anew, which can cost far more than a step
                // of the turn did so far.
                if relay.as_ref().is_some_and(|relay| relay.prices_requests()) {
                    let of = (run.run_id.as_str(), run.send_id.as_str());
                    let provider = super::provider_names::fleet_provider(&head.provider);
                    let size = self.request_size(reference, of, provider, &head.model);
                    if let Some(size) = Box::pin(size).await {
                        size.name(&mut question, &run.run_id);
                    }
                }
                Box::new(OpenChange {
                    generation: moment.generation,
                    offer: RunModelOffer {
                        run_id: run.run_id.clone(),
                        admission_id,
                        generation: offer_number,
                        selection,
                    },
                    requested_tier,
                    question,
                    routing_cleanup: false,
                    stage: Stage::Asking,
                })
            }
        };
        let key = (reference.to_owned(), open.offer.admission_id.clone());
        if self
            .model_change_flights
            .told
            .lock()
            .unwrap()
            .contains(&key)
            || !self
                .model_change_flights
                .asking
                .lock()
                .unwrap()
                .insert(key.clone())
        {
            return Ok(());
        }
        let flight = Flight {
            flights: &self.model_change_flights,
            key,
        };
        run.model_change = Some(open.clone());
        self.store.write(reference, |tx| {
            tx.put_run_state(&run.run_id, &run)?;
            if matches!(open.stage, Stage::Asking) {
                tx.put_session(&session, self.now())?;
            }
            Ok(())
        })?;
        drop(guard);

        if matches!(open.stage, Stage::Asking)
            || relay.as_ref().is_some_and(|relay| {
                !relay.has_model_admission(reference, &run.run_id, &open.offer.admission_id)
            })
        {
            let answer = Box::pin(self.check_model_offer(
                reference,
                &session,
                &run,
                &*host,
                &open,
                relay.as_ref(),
            ))
            .await;
            let failure = match answer {
                Ok(next) => {
                    open.offer.selection = next.selection.clone();
                    open.routing_cleanup = next.credential.is_some();
                    open.stage = Stage::Offered { next };
                    None
                }
                Err(causes) => Some(causes),
            };
            let _guard = self.lock(reference).await;
            let Some((mut current, mut live)) =
                self.model_offer_still_wanted(reference, &session, &open)?
            else {
                self.discard_unstarted_offer(reference, &run, &open, relay.as_deref())?;
                return Ok(());
            };
            if let Some(causes) = failure {
                if let Some(relay) = &relay {
                    relay.release_model_admission(reference, &run.run_id, &open.offer.admission_id);
                }
                self.fail_model_change(reference, current, live, open, causes, &[])?;
                return Ok(());
            }
            let old = live.model_change.replace(open.clone());
            current.head_selection.model_offer.restore =
                run_selection(&live).map(|selection| RestoreHostModel {
                    run_id: live.run_id.clone(),
                    number: open.offer.generation,
                    selection,
                });
            self.store.write(reference, |tx| {
                if let Some(kept) = old
                    .as_ref()
                    .and_then(|old| old.inactive_hold())
                    .filter(|old| {
                        !open
                            .inactive_hold()
                            .is_some_and(|new| new.same_reservation(old))
                    })
                {
                    owe_inactive_hold(tx, &live, Some(kept))?;
                }
                tx.put_run_state(&live.run_id, &live)?;
                tx.put_session(&current, self.now())
            })?;
        }

        let answer = host.offer_run_model(reference, &open.offer).await;
        let _guard = self.lock(reference).await;
        if let Err(refusal) = answer {
            if let Some((current, live)) =
                self.model_offer_still_wanted(reference, &session, &open)?
            {
                if live
                    .model_change
                    .as_ref()
                    .is_some_and(|open| matches!(open.stage, Stage::Offered { .. }))
                {
                    let causes = refusal_causes(&refusal, &open.offer.selection, &session.harness);
                    if let Some(relay) = &relay {
                        relay.release_model_admission(
                            reference,
                            &run.run_id,
                            &open.offer.admission_id,
                        );
                    }
                    self.fail_model_change(reference, current, live, open, causes, &[])?;
                    self.kick_model_change(reference);
                }
            } else {
                self.discard_unstarted_offer(reference, &run, &open, relay.as_deref())?;
                self.kick_model_change(reference);
            }
        } else {
            if let Some((mut current, mut live)) =
                self.model_offer_still_wanted(reference, &session, &open)?
            {
                self.model_change_flights
                    .told
                    .lock()
                    .unwrap()
                    .insert(flight.key.clone());
                if live.is_plan_paused() && matches!(open.stage, Stage::Offered { .. }) {
                    self.store.write(reference, |tx| {
                        Self::install_offer(&mut live, &mut current, None)?;
                        if self.go_on_after_plan(tx, &mut live, self.now())?.is_none() {
                            tx.put_session(&current, self.now())?;
                        }
                        Ok(())
                    })?;
                    self.wake.notify_one();
                }
            } else {
                self.discard_unstarted_offer(reference, &run, &open, relay.as_deref())?;
                self.kick_model_change(reference);
            }
        }
        Ok(())
    }

    fn forget_model_offer(&self, reference: &str, admission_id: &str) {
        self.model_change_flights
            .told
            .lock()
            .unwrap()
            .remove(&(reference.to_owned(), admission_id.to_owned()));
    }

    fn forget_session_model_offers(&self, reference: &str) {
        self.model_change_flights
            .told
            .lock()
            .unwrap()
            .retain(|(session, _)| session != reference);
    }

    /// A process can exit after settling the request but before queuing the routing ends.
    /// The run keeps the admission ids, so each release can be retried after restart.
    fn finish_settled_model_admissions(
        &self,
        reference: &str,
        run: &mut RunRecord,
    ) -> Result<(), Refusal> {
        let Some(open) = run.model_change.as_mut().filter(|open| {
            open.routing_cleanup && matches!(open.stage, Stage::Failed | Stage::Settled)
        }) else {
            return Ok(());
        };
        let Some(relay) = self.change_relay() else {
            return Ok(());
        };
        let admission = &open.offer.admission_id;
        if matches!(open.stage, Stage::Settled) {
            relay.finish_model_predecessors(reference, &run.run_id, admission);
            run.model_change = None;
        } else {
            if relay.model_trial_started(reference, &run.run_id, admission) {
                relay.finish_rejected_model_admission(reference, &run.run_id, admission);
            } else {
                relay.release_model_admission(reference, &run.run_id, admission);
            }
            open.routing_cleanup = false;
        }
        self.store
            .write(reference, |tx| tx.put_run_state(&run.run_id, run))?;
        Ok(())
    }

    fn discard_unstarted_offer(
        &self,
        reference: &str,
        before: &RunRecord,
        open: &OpenChange,
        relay: Option<&crate::routing::Relay>,
    ) -> Result<(), Refusal> {
        let release = self.store.write(reference, |tx| {
            let Some(mut run) = tx.run_state::<RunRecord>(&open.offer.run_id)? else {
                owe_inactive_hold(tx, before, open.inactive_hold())?;
                return Ok(true);
            };
            if !run.terminal()
                && run.model_change.as_ref().is_some_and(|kept| {
                    kept.offer.admission_id == open.offer.admission_id
                        && matches!(kept.stage, Stage::FirstRequest { .. })
                })
            {
                return Ok(false);
            }
            owe_inactive_hold(tx, &run, open.inactive_hold())?;
            if let Some(kept) = run
                .model_change
                .as_ref()
                .filter(|kept| kept.offer.admission_id == open.offer.admission_id)
            {
                owe_inactive_hold(tx, &run, kept.inactive_hold())?;
            }
            if !run.terminal()
                && run.model_change.as_ref().is_some_and(|kept| {
                    kept.offer.admission_id == open.offer.admission_id
                        && matches!(kept.stage, Stage::Asking | Stage::Offered { .. })
                })
            {
                run.model_change = None;
                tx.put_run_state(&run.run_id, &run)?;
            }
            Ok(true)
        })?;
        if release {
            if let Some(relay) = relay {
                relay.release_model_admission(
                    reference,
                    &open.offer.run_id,
                    &open.offer.admission_id,
                );
            }
            self.forget_model_offer(reference, &open.offer.admission_id);
        }
        Ok(())
    }

    fn model_offer_still_wanted(
        &self,
        reference: &str,
        before: &SessionRecord,
        open: &OpenChange,
    ) -> Result<Option<(SessionRecord, RunRecord)>, Refusal> {
        let Some(current) = self.session(reference)? else {
            return Ok(None);
        };
        let Some(run) = self.admitted_run(reference)? else {
            return Ok(None);
        };
        if current.incarnation != before.incarnation
            || current.key != before.key
            || run.run_id != open.offer.run_id
            || !current
                .head_selection
                .model_change
                .as_ref()
                .is_some_and(|moment| {
                    moment.generation == open.generation && moment.from == Moment::NextStep
                })
            || !run
                .model_change
                .as_ref()
                .is_some_and(|current| current.offer.admission_id == open.offer.admission_id)
            || !self.model_change_ready(reference, &current, &run)
        {
            return Ok(None);
        }
        Ok(Some((current, run)))
    }

    #[allow(clippy::too_many_arguments)]
    async fn check_model_offer(
        &self,
        reference: &str,
        session: &SessionRecord,
        run: &RunRecord,
        host: &dyn super::host::Host,
        open: &OpenChange,
        relay: Option<&std::sync::Arc<crate::routing::Relay>>,
    ) -> Result<ModelFacts, Value> {
        let selected = &open.offer.selection;
        let model = crate::management::OpenModel {
            provider: selected.provider.clone(),
            id: selected.model.clone(),
        };
        if let Some(problem) = self.model_unavailable(host, &session.harness, &model).await {
            return Err(refusal_causes(
                &problem.refusal(&model),
                selected,
                &session.harness,
            ));
        }
        if !host
            .model_route(&model, &session.project_root)
            .await
            .is_ok_and(|route| route.is_some())
        {
            return Err(super::causes::model_change_failure(
                &json!({"provider_code": "model_unknown"}),
                Some(&json!(selected)),
                Some(&session.harness),
                None,
            ));
        }
        let requested_tier = open.requested_tier;
        let facts = self
            .admit_model_change_facts(&model.provider, &model.id)
            .await;
        let mut temperature = run.temperature;
        if let (Some(temperature), Some((_, range, _))) = (&mut temperature, &facts) {
            temperature.range = Some(*range);
        }
        let mut next = ModelFacts {
            selection: selected.clone(),
            requested_tier,
            applied_tier: Some(requested_tier),
            limits: None,
            effort_change_cache: facts.as_ref().map(|(effort, _, _)| *effort),
            temperature,
            serving: facts.and_then(|(_, _, serving)| serving),
            budget_hold: None,
            credential: None,
            hold_start: None,
        };
        let Some(relay) = relay else {
            if run.route_decision_id.is_some()
                && super::routing::gateway_owns_accounts(&session.harness)
            {
                return Err(super::causes::model_change_failure(
                    &json!(super::send::decision_refused()),
                    Some(&json!(selected)),
                    Some(&session.harness),
                    None,
                ));
            }
            return Ok(next);
        };
        let deadline = tokio::time::Instant::now() + crate::routing::TIMEOUT;
        let answer = self
            .ask_model_admission(reference, run, open, relay, deadline)
            .await;
        let crate::routing::Admission::Chosen(choice) = &answer.admission else {
            return Err(selection_causes(&answer, selected));
        };
        next.applied_tier = answer.tier_chosen.or(Some(requested_tier));
        next.selection.service_tier = next.applied_tier;
        next.limits = answer.model_offer_limits;
        next.budget_hold = answer.model_offer_hold;
        next.credential = Some(choice.credential_id.clone());
        Ok(next)
    }

    async fn ask_model_admission(
        &self,
        reference: &str,
        run: &RunRecord,
        open: &OpenChange,
        relay: &std::sync::Arc<crate::routing::Relay>,
        deadline: tokio::time::Instant,
    ) -> crate::routing::Selection {
        // An offer can be recovered from a record written before it carried the
        // caller's decision. Never replay that question without the decision.
        let strict = run.route_decision_id.as_deref().filter(|_| {
            self.session(reference).is_ok_and(|session| {
                session
                    .is_some_and(|session| super::routing::gateway_owns_accounts(&session.harness))
            })
        });
        let mut question = std::borrow::Cow::Borrowed(&open.question);
        if let Some(decision) = strict {
            question.to_mut()["decision_id"] = json!(decision);
        }
        relay
            .select_recorded_until(
                reference,
                &run.run_id,
                super::provider_names::fleet_provider(&open.offer.selection.provider),
                &open.offer.selection.model,
                None,
                None,
                None,
                strict,
                Some(open.offer.admission_id.clone()),
                open.question["head_turn"] == true,
                run.scope.as_ref(),
                Some(crate::routing::SelectionFence {
                    can_wait: false,
                    revision: run.spend_revision(),
                    side: false,
                    held: run.budget_hold.is_some(),
                    preserve_hold: true,
                    model_offer: true,
                    model_trial: true,
                }),
                open.requested_tier,
                true,
                None,
                Some(question.as_ref()),
                false,
                deadline,
                || self.now(),
            )
            .await
    }

    pub(super) async fn account_for_model_request(
        &self,
        reference: &str,
        run: &RunRecord,
        open: &OpenChange,
        relay: &std::sync::Arc<crate::routing::Relay>,
        candidates: Option<&Value>,
        deadline: tokio::time::Instant,
    ) -> Option<crate::routing::Selection> {
        let id = &open.offer.admission_id;
        if relay.model_trial_started(reference, &run.run_id, id) {
            return None;
        }
        let mut revision = run.spend_revision();
        let kept = relay.has_model_admission(reference, &run.run_id, id);
        if kept
            && run.route_decision_id.as_deref().is_some_and(|decision| {
                self.session(reference).is_ok_and(|session| {
                    session.is_some_and(|session| {
                        super::routing::gateway_owns_accounts(&session.harness)
                    })
                }) && !relay.model_admission_matches_decision(
                    reference,
                    &run.run_id,
                    id,
                    decision,
                    self.now(),
                )
            })
        {
            let mut answer = crate::routing::Selection::of(crate::routing::Admission::Refused(
                "unknown_decision".into(),
            ));
            answer.refused = Some("unknown_decision".into());
            return Some(answer);
        }
        if !kept {
            let answer = self
                .ask_model_admission(reference, run, open, relay, deadline)
                .await;
            let crate::routing::Admission::Chosen(choice) = &answer.admission else {
                return Some(answer);
            };
            let installed = self.store.write(reference, |tx| {
                let Some(mut live) = tx.run_state::<RunRecord>(&run.run_id)?.filter(|live| {
                    !live.terminal()
                        && !live.cancel_requested
                        && live.model_change.as_ref().is_some_and(|open| {
                            open.offer.admission_id == *id
                                && matches!(open.stage, Stage::FirstRequest { .. })
                        })
                }) else {
                    owe_inactive_hold(tx, run, answer.model_offer_hold.as_ref())?;
                    return Ok(None);
                };
                let replaced = live.budget_hold.clone();
                place_model_hold(
                    &mut live,
                    answer.model_offer_hold.clone(),
                    Some(&choice.credential_id),
                )?;
                owe_inactive_hold(tx, &live, replaced.as_ref())?;
                tx.put_run_state(&live.run_id, &live)?;
                Ok(Some(live.spend_revision()))
            });
            let Ok(Some(installed)) = installed else {
                relay.release_model_admission(reference, &run.run_id, id);
                return Some(crate::routing::Selection::of(
                    crate::routing::Admission::Unavailable("store"),
                ));
            };
            revision = installed;
        }
        relay
            .take_model_admission(reference, &run.run_id, id, candidates)
            .map(|mut selection| {
                selection.spend_revision = Some(revision);
                selection
            })
    }

    fn fail_model_change(
        &self,
        reference: &str,
        mut session: SessionRecord,
        mut run: RunRecord,
        mut open: Box<OpenChange>,
        causes: Value,
        release: &[PlacedHold],
    ) -> Result<(), Refusal> {
        let now = self.now();
        let failure = Failure { at_ms: now, causes };
        if let Some(moment) = session
            .head_selection
            .model_change
            .as_mut()
            .filter(|moment| {
                moment.generation == open.generation
                    && moment.run_id.as_deref() == Some(&run.run_id)
            })
        {
            moment.from = Moment::NextRun;
            moment.failed = Some(failure.clone());
        }
        let event = json!({"event": {"type": MODEL_CHANGE_FAILED, "run_id": run.run_id,
            "model": wire_selection(&open.offer.selection), "causes": failure.causes}});
        self.store.write(reference, |tx| {
            owe_inactive_hold(tx, &run, open.inactive_hold())?;
            for hold in release {
                owe_inactive_hold(tx, &run, Some(hold))?;
            }
            open.stage = Stage::Failed;
            run.model_change = Some(open);
            tx.put_session(&session, now)?;
            tx.put_run_state(&run.run_id, &run)?;
            tx.event(event);
            Ok(())
        })?;
        Ok(())
    }

    /// Call before dispatching a main request, including a retry that got no answer.
    /// An old request that was already being built retains its own selection.
    pub async fn commit_run_model(
        &self,
        reference: &str,
        run_id: &str,
        step: &str,
        selection: &PlanModel,
    ) -> Result<ModelRequest, Refusal> {
        if !self.takes_mid_run_model() {
            return Ok(ModelRequest::Unchanged);
        }
        let _guard = self.lock(reference).await;
        let Some(mut session) = self.session(reference)? else {
            return Ok(ModelRequest::Unchanged);
        };
        let Some(mut run) = self
            .admitted_run(reference)?
            .filter(|run| run.run_id == run_id)
        else {
            return Ok(ModelRequest::Superseded);
        };
        let same = run_selection(&run).is_none_or(|current| same_selection(&current, selection));
        let Some(open) = run.model_change.as_ref() else {
            return Ok(if same {
                ModelRequest::Unchanged
            } else {
                ModelRequest::Superseded
            });
        };
        match &open.stage {
            Stage::FirstRequest {
                step: existing,
                previous,
                ..
            } => {
                if same && existing.as_deref().is_none_or(|existing| existing == step) {
                    if existing.is_none() {
                        if let Stage::FirstRequest { step: existing, .. } =
                            &mut run.model_change.as_mut().expect("open change").stage
                        {
                            *existing = Some(step.to_owned());
                        }
                        self.store
                            .write(reference, |tx| tx.put_run_state(&run.run_id, &run))?;
                    }
                    return Ok(ModelRequest::Provisional);
                }
                return Ok(if same_selection(&previous.selection, selection) {
                    ModelRequest::Unchanged
                } else {
                    ModelRequest::Superseded
                });
            }
            Stage::Offered { .. }
                if same_selection(&open.offer.selection, selection)
                    && !same
                    && self.model_change_ready(reference, &session, &run)
                    && session
                        .head_selection
                        .model_change
                        .as_ref()
                        .is_some_and(|moment| {
                            moment.generation == open.generation && moment.from == Moment::NextStep
                        }) => {}
            _ => {
                return Ok(if same {
                    ModelRequest::Unchanged
                } else {
                    ModelRequest::Superseded
                })
            }
        }
        self.store.write(reference, |tx| {
            Self::install_offer(&mut run, &mut session, Some(step.to_owned()))?;
            tx.put_run_state(&run.run_id, &run)?;
            tx.put_session(&session, self.now())
        })?;
        // The store now holds the new model and the ID of its account reservation.
        // The host still awaits permission to send that model its first request.
        #[cfg(feature = "runner-crash-hooks")]
        super::crash_hook::reached("ModelChangeRecorded");
        Ok(ModelRequest::Provisional)
    }

    fn install_offer(
        run: &mut RunRecord,
        session: &mut SessionRecord,
        step: Option<String>,
    ) -> rusqlite::Result<()> {
        let mut open = run
            .model_change
            .take()
            .expect("there is an offer to install");
        let Stage::Offered { next } = open.stage else {
            unreachable!("offer is not ready")
        };
        let previous =
            ModelFacts::of(run, session).expect("a model change starts from a known selection");
        next.install(run, session)?;
        open.stage = Stage::FirstRequest {
            step,
            previous,
            previous_restart: run.restart.clone().map(Box::new),
            previous_mark: session.change.last_request.clone().map(Box::new),
            plan: None,
        };
        run.model_change = Some(open);
        Ok(())
    }

    /// Settle the provisional first request: the model answers, a tool call included, or nobody
    /// can say any more that it did nothing for it. Either way the run stays on it.
    pub async fn confirm_run_model(
        &self,
        reference: &str,
        run_id: &str,
        step: &str,
    ) -> Result<bool, Refusal> {
        if !self.takes_mid_run_model() {
            return Ok(false);
        }
        let guard = self.lock(reference).await;
        let Some(mut run) = self
            .admitted_run(reference)?
            .filter(|run| run.run_id == run_id)
        else {
            return Ok(false);
        };
        let Some(open) = run
            .model_change
            .as_ref()
            .filter(|open| first_step(open, step))
        else {
            return Ok(false);
        };
        let admission_id = open.offer.admission_id.clone();
        let Some(mut session) = self.session(reference)? else {
            return Ok(false);
        };
        let host_offer = &mut session.head_selection.model_offer;
        let confirmed_host_offer = host_offer
            .restore
            .as_ref()
            .is_some_and(|restore| restore.number == open.offer.generation);
        if confirmed_host_offer {
            host_offer.restore = None;
        }
        let accepted_generation = open.generation;
        let settled_moment = session
            .head_selection
            .model_change
            .as_ref()
            .is_some_and(|moment| moment.generation == accepted_generation);
        if settled_moment {
            if session.change.pending.is_some()
                && matches!(open.stage, Stage::FirstRequest { plan: None, .. })
            {
                session
                    .head_selection
                    .model_change
                    .as_mut()
                    .expect("there is a choice")
                    .keep_plan_for_next_run = true;
            } else {
                session.head_selection.model_change = None;
            }
        }
        let together = match &open.stage {
            Stage::FirstRequest {
                plan: Some(plan), ..
            } => Box::pin(self.apply_staged_model_plan(reference, session.clone(), plan)).await?,
            _ => false,
        };
        if !together {
            self.store.write(reference, |tx| {
                if settle_model_request_in(tx, &session, &mut run, step)? {
                    tx.put_run_state(run_id, &run)?;
                    if settled_moment || confirmed_host_offer {
                        tx.put_session(&session, self.now())?;
                    }
                }
                Ok(())
            })?;
        }
        if let Some(mut settled) = self.admitted_run(reference)? {
            self.finish_settled_model_admissions(reference, &mut settled)?;
        }
        drop(guard);
        self.forget_model_offer(reference, &admission_id);
        if ChoiceMoment::waits_to_offer(&session) {
            self.kick_model_change(reference);
        }
        Ok(true)
    }

    /// Use only for a refusal that proves this request neither answered nor incurred a charge.
    /// The caller can send again on the returned selection; it must ask routing as usual.
    pub async fn reject_run_model(
        &self,
        reference: &str,
        run_id: &str,
        step: &str,
        causes: Value,
    ) -> Result<Option<PlanModel>, Refusal> {
        if !self.takes_mid_run_model() {
            return Ok(None);
        }
        let guard = self.lock(reference).await;
        let Some(mut session) = self.session(reference)? else {
            return Ok(None);
        };
        let Some(mut run) = self
            .admitted_run(reference)?
            .filter(|run| run.run_id == run_id && !run.cancel_requested)
        else {
            return Ok(None);
        };
        let Some(open) = run
            .model_change
            .take()
            .filter(|open| first_step(open, step))
        else {
            return Ok(None);
        };
        let Stage::FirstRequest {
            previous,
            previous_restart,
            previous_mark,
            ..
        } = &open.stage
        else {
            unreachable!()
        };
        let restored = previous.selection.clone();
        let admission = open.offer.admission_id.clone();
        let relay = self.change_relay();
        let new_started = relay
            .as_ref()
            .is_some_and(|relay| relay.model_trial_started(reference, run_id, &admission));
        let mut previous = previous.clone();
        let mut release: Vec<_> = run.budget_hold.clone().into_iter().collect();
        if new_started
            || previous
                .budget_hold
                .as_ref()
                .is_some_and(|hold| hold.expires_at_ms <= self.now())
        {
            release.extend(previous.budget_hold.take());
            previous.hold_start = None;
        }
        previous
            .install(&mut run, &mut session)
            .map_err(|error| Box::new(error) as super::Error)?;
        run.restart = previous_restart.as_deref().cloned();
        session.change.last_request = previous_mark.as_deref().cloned();
        let causes = super::causes::model_change_failure(
            &json!({"detail": {"causes": causes}}),
            Some(&json!(&open.offer.selection)),
            Some(&session.harness),
            None,
        );
        let restore = session
            .head_selection
            .model_offer
            .restore
            .clone()
            .filter(|restore| restore.number == open.offer.generation);
        let offer_waits = ChoiceMoment::waits_to_offer(&session);
        self.fail_model_change(reference, session, run, open, causes, &release)?;
        if let Some(mut settled) = self.admitted_run(reference)? {
            self.finish_settled_model_admissions(reference, &mut settled)?;
        }
        drop(guard);
        self.model_change_flights
            .told
            .lock()
            .unwrap()
            .remove(&(reference.to_owned(), admission.clone()));
        if let Some(restore) = restore {
            let Some(current) = self.session(reference)? else {
                return Ok(None);
            };
            self.restore_host_model(reference, &current, &restore)
                .await?;
        }
        if offer_waits {
            self.kick_model_change(reference);
        }
        Ok(Some(restored))
    }

    /// An adapter has evidence that selection or login resolution stopped this request
    /// before it reached the provider. Otherwise use ordinary error handling, not a retry.
    pub async fn reject_run_model_error(
        &self,
        reference: &str,
        run_id: &str,
        step: &str,
        error: &cortexkit_role_llm_runner::run::RunError,
    ) -> Result<Option<PlanModel>, Refusal> {
        if !self.takes_mid_run_model() {
            return Ok(None);
        }
        let current = self
            .admitted_run(reference)?
            .filter(|run| run.run_id == run_id);
        let chosen = current
            .as_ref()
            .and_then(run_selection)
            .map(|selection| json!(selection));
        let causes =
            super::causes::model_change_failure(&json!(error), chosen.as_ref(), None, None);
        self.reject_run_model(reference, run_id, step, causes).await
    }

    /// The first request on a new model ended with `error`, before the model did anything.
    pub(super) async fn reject_model_for(
        &self,
        reference: &str,
        harness: &str,
        run: &RunRecord,
        error: &cortexkit_role_llm_runner::run::RunError,
    ) {
        let chosen = run_selection(run).map(|selection| json!(selection));
        let causes = super::causes::model_change_failure(
            &json!(error),
            chosen.as_ref(),
            Some(harness),
            None,
        );
        self.reject_model_before_request(reference, run, causes)
            .await;
    }

    pub(super) async fn reject_model_before_request(
        &self,
        reference: &str,
        run: &RunRecord,
        causes: Value,
    ) -> Option<super::spend_check::Stop> {
        if !self.takes_mid_run_model() {
            return None;
        }
        let step = run.provisional_model_step()?;
        match Box::pin(self.reject_run_model(reference, &run.run_id, step, causes)).await {
            Ok(Some(_)) => Some(super::spend_check::Stop::ModelChangeFailed),
            // A stale gate must not write a pause on the restored selection. If the host
            // could not restore its model, a later observation retries that restoration.
            Ok(None) | Err(_) => Some(super::spend_check::Stop::RunEnded),
        }
    }

    pub(super) fn model_plan_request(
        &self,
        reference: &str,
        run_id: &str,
        step: &str,
    ) -> Result<Option<RunRecord>, Refusal> {
        if !self.takes_mid_run_model() {
            return Ok(None);
        }
        Ok(self.admitted_run(reference)?.filter(|run| {
            run.run_id == run_id
                && run
                    .model_change
                    .as_ref()
                    .is_some_and(|open| first_step(open, step))
        }))
    }

    pub(super) fn keep_staged_model_plan(
        &self,
        reference: &str,
        mut run: RunRecord,
        plan: StagedPlan,
    ) -> Result<super::session_change::MidRunApplied, Refusal> {
        let Stage::FirstRequest { plan: staged, .. } = &mut run
            .model_change
            .as_mut()
            .expect("a provisional request has an open change")
            .stage
        else {
            unreachable!()
        };
        *staged = Some(Box::new(plan));
        let offer = Self::model_request_surface(&run).expect("the request just staged a surface");
        self.store
            .write(reference, |tx| tx.put_run_state(&run.run_id, &run))?;
        Ok(offer)
    }

    pub(super) fn provisional_reasoning_floor(
        &self,
        reference: &str,
        session: &SessionRecord,
    ) -> Result<Option<super::signed_floor::Floor>, Refusal> {
        if !self.takes_mid_run_model() {
            return Ok(None);
        }
        let Some(run) = self.admitted_run(reference)? else {
            return Ok(None);
        };
        let Some(open) = run.model_change.as_ref() else {
            return Ok(None);
        };
        let Stage::FirstRequest {
            step: Some(step),
            previous,
            ..
        } = &open.stage
        else {
            return Ok(None);
        };
        if !incompatible_reasoning(&previous.selection, &open.offer.selection) {
            return Ok(None);
        };
        Ok(self
            .store
            .snapshot(reference, |tx| tx.entry_ordinal(&run.lineage, step))?
            .map(|through_ordinal| super::signed_floor::Floor {
                through_mid: step.clone(),
                through_ordinal,
                tools_digest: super::signed_floor::offered_tools(session).digest(),
                signed_parts: Some(cortexkit_role_compaction::rules::SignedParts::Bound),
            }))
    }

    pub(super) fn model_request_surface(
        run: &RunRecord,
    ) -> Option<super::session_change::MidRunApplied> {
        let Stage::FirstRequest {
            plan: Some(plan), ..
        } = &run.model_change.as_ref()?.stage
        else {
            return None;
        };
        Some(super::session_change::MidRunApplied {
            generation: plan.pending.generation,
            surface: plan.surface.clone(),
        })
    }
}

/// A staged plan and the new selection become effective together, ahead of the step's
/// response stamps and the host's first frame.
pub(super) fn settle_model_request_in(
    tx: &mut super::store::Tx<'_>,
    session: &SessionRecord,
    run: &mut RunRecord,
    step: &str,
) -> rusqlite::Result<bool> {
    if !run
        .model_change
        .as_ref()
        .is_some_and(|open| first_step(open, step))
    {
        return Ok(false);
    }
    let mut open = run
        .model_change
        .take()
        .expect("there is a matching provisional request");
    let Stage::FirstRequest {
        previous,
        previous_restart,
        ..
    } = std::mem::replace(&mut open.stage, Stage::Settled)
    else {
        unreachable!()
    };
    owe_inactive_hold(tx, run, previous.budget_hold.as_ref())?;
    // The new model answers, so the turn no longer waits to spend on the earlier one.
    if let Some((owner, request_id)) = previous_restart
        .as_deref()
        .and_then(super::restart::Restart::open_card)
    {
        tx.owe_card_withdrawal(owner, request_id, run.scope.as_ref())?;
    }
    if let Some(after) = tx.entry_ordinal(&run.lineage, step)? {
        if incompatible_reasoning(&previous.selection, &open.offer.selection) {
            super::signed_floor::record_at(
                tx,
                step.to_owned(),
                after,
                super::signed_floor::offered_tools(session).digest(),
            )?;
        }
        let mut from = previous.selection;
        from.service_tier = previous.applied_tier;
        run.model_boundaries.push(Boundary {
            after,
            from,
            to: open.offer.selection.clone(),
        });
    }
    let event = LiveEvent::ModelChanged(ModelChanged::new(
        &run.run_id,
        wire_selection(&open.offer.selection),
    ));
    tx.first_event(json!({"event": event}))?;
    if open.routing_cleanup {
        run.model_change = Some(open);
    }
    Ok(true)
}

/// One pass over a session's choice, counted from when it's started.
struct ChoicePass {
    runner: std::sync::Arc<Runner>,
    reference: String,
}

impl ChoicePass {
    fn begin(runner: std::sync::Arc<Runner>, reference: &str) -> Self {
        *runner
            .model_change_flights
            .passes
            .lock()
            .unwrap()
            .entry(reference.to_owned())
            .or_default() += 1;
        Self {
            runner,
            reference: reference.to_owned(),
        }
    }
}

impl Drop for ChoicePass {
    fn drop(&mut self) {
        let mut passes = self.runner.model_change_flights.passes.lock().unwrap();
        if let Some(count) = passes.get_mut(&self.reference) {
            *count -= 1;
            if *count == 0 {
                passes.remove(&self.reference);
            }
        }
    }
}

struct Flight<'a> {
    flights: &'a Flights,
    key: (String, String),
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        self.flights.asking.lock().unwrap().remove(&self.key);
    }
}

fn refusal_causes(refusal: &Refusal, chosen: &PlanModel, program: &str) -> Value {
    super::causes::model_change_failure(
        &json!({"provider_code": refusal.code, "detail": refusal.detail}),
        Some(&json!(chosen)),
        Some(program),
        None,
    )
}

pub(super) fn selection_causes(answer: &crate::routing::Selection, chosen: &PlanModel) -> Value {
    answer.model_failure_causes.clone().unwrap_or_else(|| super::causes::model_change_failure(
        &json!({"provider_code": answer.refused.as_deref().map(crate::routing::run_error_code), "detail": {"causes": answer.refusal_causes()}}),
        Some(&json!(chosen)), None, None,
    ))
}

pub(super) fn spend_failure_causes(
    limit: Option<&cortexkit_role_budget::SpendLimitReached>,
) -> Value {
    let error = match limit {
        Some(limit) => json!({"provider_code": "spend_limit_reached", "detail": limit}),
        None => json!({"provider_code": "spending_unsettled"}),
    };
    super::causes::model_change_failure(&error, None, None, None)
}

fn first_step(open: &OpenChange, step: &str) -> bool {
    matches!(&open.stage, Stage::FirstRequest { step: Some(existing), .. } if existing == step)
}

fn incompatible_reasoning(a: &PlanModel, b: &PlanModel) -> bool {
    a.provider != b.provider || a.model != b.model
}

fn same_selection(a: &PlanModel, b: &PlanModel) -> bool {
    a.provider == b.provider
        && a.model == b.model
        && a.variant == b.variant
        && a.service_tier.unwrap_or_default() == b.service_tier.unwrap_or_default()
}

impl Runner {
    pub(super) fn refresh_model_choice(
        &self,
        request: &cortexkit_role_llm_runner::session_change::RelaunchRefreshRequest,
    ) -> Result<RefreshChoice, Refusal> {
        request
            .check_model_choice(self.takes_mid_run_model())
            .map_err(Refusal::invalid)?;
        Ok(RefreshChoice {
            from: request.model_from,
            basis: request.model_basis.clone(),
        })
    }

    pub(super) fn check_model_offer_host(
        &self,
        session: &SessionRecord,
        request: &RefreshChoice,
    ) -> Result<(), Refusal> {
        if request.from == Some(Moment::NextStep)
            && !self
                .host_for(session)
                .is_ok_and(|host| host.takes_run_model_offers())
        {
            return Err(Refusal::invalid(MODEL_FROM));
        }
        Ok(())
    }

    pub(super) fn accept_model_choice(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
        model: Option<PlanModel>,
        request: &RefreshChoice,
        generation: u64,
        answer: &mut Value,
    ) -> Result<(bool, Option<String>), Refusal> {
        self.check_model_offer_host(session, request)?;
        let now = self.now();
        let track = self.takes_mid_run_model();
        let before = track
            .then(|| session.head_selection.current.clone())
            .flatten();
        let changed = session
            .head_selection
            .plan_selected(model, now, !request.is_empty());
        if !track || (!changed && request.is_empty()) {
            return Ok((changed, None));
        }
        let mut moment = ChoiceMoment {
            from: Moment::NextRun,
            since_ms: now,
            generation,
            run_id: None,
            failed: None,
            keep_plan_for_next_run: false,
        };
        let mut notify = None;
        // A turn that the host has taken shows as running, also while its first request is out
        // and nothing of it is stored yet.
        if let Some(run) = self.admitted_run(session_ref)? {
            moment.run_id = Some(run.run_id.clone());
            let follows = self.follows_head_model(session_ref, session, &run)?;
            if request.from == Some(Moment::NextStep)
                && request.basis.as_deref().is_some_and(|basis| {
                    run_selection(&run).is_some_and(|selection| {
                        model_basis_matches(basis, &run.run_id, &selection)
                    })
                })
                && follows
            {
                moment.from = Moment::NextStep;
            }
            if follows
                && previous_selection(&run)
                    .or_else(|| run_selection(&run))
                    .is_some_and(|running| {
                        differs_from_head(session, &running)
                            || session
                                .head_selection
                                .model_change
                                .as_ref()
                                .is_some_and(|old| {
                                    old.run_id.as_deref() == Some(&run.run_id)
                                        && !old.keep_plan_for_next_run
                                        && differs_from_choice(before.as_ref(), &running)
                                })
                    })
            {
                notify = Some(run.run_id);
            }
        }
        if request.from.is_some() {
            answer[MODEL_FROM] = json!(moment.from);
        }
        session.head_selection.model_change = Some(moment);
        Ok((changed, notify))
    }

    pub(super) fn follows_head_model(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        run: &RunRecord,
    ) -> Result<bool, super::Error> {
        if run.terminal()
            || run.lineage != session.lineage
            || super::fork::billed_by_rows(&session.session)
            || session.host.as_ref().is_some_and(|host| {
                super::fork::billed_by_rows(&host.native_id.0) || self.fork_child(&host.native_id.0)
            })
        {
            return Ok(false);
        }
        self.store
            .snapshot(session_ref, |tx| follows_session(tx, run))
    }

    pub(super) fn put_model_change(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        run_id: Option<&str>,
        reply: &mut Value,
    ) -> Result<(), Refusal> {
        if !self.takes_mid_run_model() {
            return Ok(());
        }
        let Some(moment) = &session.head_selection.model_change else {
            return Ok(());
        };
        let Some(run) = self
            .admitted_run(session_ref)?
            .filter(|run| run_id.is_none_or(|run_id| run.run_id == run_id))
        else {
            return Ok(());
        };
        if !self.follows_head_model(session_ref, session, &run)? {
            return Ok(());
        }
        if moment.run_id.as_deref() != Some(&run.run_id) || moment.keep_plan_for_next_run {
            return Ok(());
        }
        if let Some(running) = previous_selection(&run).or_else(|| run_selection(&run)) {
            if differs_from_head(session, &running) {
                let mut value = json!(ModelChange::new(
                    wire_selection(&running),
                    moment.from,
                    moment.since_ms
                ));
                if let Some(failed) = &moment.failed {
                    // Causes from another module may contain evidence this decoder does not know.
                    value["failed"] = json!(failed);
                }
                reply[MODEL_CHANGE] = value;
            }
        }
        Ok(())
    }

    /// Do not let a plan made for the chosen model reach the run that precedes it.
    pub(super) fn model_plan_waits(&self, session_ref: &str, session: &SessionRecord) -> bool {
        if !self.takes_mid_run_model() {
            return false;
        }
        let Some(moment) = session
            .head_selection
            .model_change
            .as_ref()
            .filter(|moment| moment.run_id.is_some())
        else {
            return false;
        };
        match self.admitted_run(session_ref) {
            Ok(Some(run)) if moment.run_id.as_deref() == Some(&run.run_id) => {
                moment.keep_plan_for_next_run
                    || previous_selection(&run)
                        .or_else(|| run_selection(&run))
                        .is_none_or(|running| differs_from_head(session, &running))
            }
            Ok(_) => false,
            Err(_) => true,
        }
    }

    pub(super) fn renders_chosen_model(&self, session: &SessionRecord, run: &RunRecord) -> bool {
        session
            .head_selection
            .model_change
            .as_ref()
            .zip(run.model_change.as_ref())
            .is_some_and(|(moment, open)| moment.generation == open.generation)
            || run_selection(run).is_some_and(|running| !differs_from_head(session, &running))
    }
}

fn previous_selection(run: &RunRecord) -> Option<PlanModel> {
    let Stage::FirstRequest { previous, .. } = &run.model_change.as_ref()?.stage else {
        return None;
    };
    Some(previous.selection.clone())
}

pub(super) fn tier_for_head_choice(
    head: &super::head_selection::Choice,
    starter: Option<&SendRecord>,
) -> ServiceTier {
    // A selected retry pins the tier when it starts, not when the person changes it later.
    starter
        .filter(|send| !super::selected_turn::tagged(send))
        .and_then(|send| send.requested_tier)
        .filter(|tier| tier.is_standard() || super::service_tier::has_levels(&head.provider))
        .unwrap_or(head.service_tier)
}

fn differs_from_head(session: &SessionRecord, running: &PlanModel) -> bool {
    differs_from_choice(session.head_selection.current.as_ref(), running)
}

fn differs_from_choice(
    choice: Option<&super::head_selection::Choice>,
    running: &PlanModel,
) -> bool {
    choice.is_some_and(|head| {
        head.provider != running.provider
            || head.model != running.model
            || head.variant != running.variant
            || head.service_tier != running.service_tier.unwrap_or_default()
    })
}

fn wire_selection(selection: &PlanModel) -> PlanModel {
    let mut value = selection.clone();
    if selection.service_tier.unwrap_or_default().is_standard() {
        value.service_tier = None;
    }
    value
}

#[cfg(test)]
mod tests;

pub(super) fn merge_model_change(reply: &mut Value, change: Value) {
    if let Some(value) = change.get(MODEL_CHANGE) {
        reply[MODEL_CHANGE] = value.clone();
    }
}
