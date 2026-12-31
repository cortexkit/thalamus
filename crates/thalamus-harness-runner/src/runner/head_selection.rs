//! A session's head selection (llm-runner's `head_selection` group): the model a run
//! runs under when the send that starts it names none.
//!
//! Two things record a switch, and the latest one recorded wins:
//! - an accepted plan whose `plan.model` differs from the last accepted one: on the send
//!   that creates the session, or on `session.refresh`;
//! - a model change the host records itself, such as a person picking a model in the
//!   host's own interface.
//!
//! A send may still name a model for the run it starts; that choice holds for that run
//! only and records no switch, just as a send tier never changes the default tier.
use cortexkit_role_llm_runner::head_selection::{PlanModel, PlanModelProblem};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thalamus_harness::ledger::RunModel;

use super::host::ModelsUnknown;
use super::model_unavailable::ModelUnavailable;
use super::service_tier::ServiceTier;
use super::Refusal;
use cortexkit_role_llm_runner::errors;

/// A model a run may run under, and when the runner recorded the switch to it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Choice {
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    #[serde(default, skip_serializing_if = "ServiceTier::is_standard")]
    pub service_tier: ServiceTier,
    pub at_ms: u64,
}

impl Choice {
    fn same_model(&self, provider: &str, model: &str, variant: Option<&str>) -> bool {
        self.provider == provider && self.model == model && self.variant.as_deref() == variant
    }

    pub fn run_model(&self) -> RunModel {
        RunModel {
            provider: self.provider.clone(),
            model: self.model.clone(),
            variant: self.variant.clone(),
        }
    }
}

/// What a session records for head selection.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeadSelection {
    /// The `plan.model` of the last plan accepted with one. A later plan records a switch
    /// only when its `plan.model` differs from this, so an unchanged plan never undoes a
    /// host switch made since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<PlanModel>,
    /// The latest switch, from a plan or from the host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<Choice>,
    /// The latest provider/model change; an effort-only variant change leaves it alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_switched_at_ms: Option<u64>,
    /// The model the runner last asked the host to run under, for a run it started. A
    /// host model other than this one is a switch the host made itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asked: Option<RunModel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) model_change: Option<super::model_change::ChoiceMoment>,
    #[serde(
        default,
        skip_serializing_if = "super::model_change::HostOfferState::is_empty"
    )]
    pub(super) model_offer: super::model_change::HostOfferState,
}

impl HeadSelection {
    pub fn default_tier(&self) -> ServiceTier {
        self.current
            .as_ref()
            .map_or_else(ServiceTier::default, |choice| choice.service_tier)
    }

    pub fn is_empty(&self) -> bool {
        self.plan.is_none()
            && self.current.is_none()
            && self.asked.is_none()
            && self.model_change.is_none()
            && self.model_offer.is_empty()
    }

    fn record_model_switch(&mut self, provider: &str, model: &str, now: u64) {
        self.model_switched_at_ms = Some(match &self.current {
            Some(current) if current.provider == provider && current.model == model => {
                self.model_switched_at_ms.unwrap_or(current.at_ms)
            }
            _ => now,
        });
    }

    /// Record an accepted plan's `plan.model`. An absent one selects nothing; one equal
    /// to the last accepted `plan.model` records no switch. Answers whether it recorded
    /// one.
    pub fn plan_accepted(&mut self, model: Option<PlanModel>, now: u64) -> bool {
        self.plan_selected(model, now, false)
    }

    pub(super) fn plan_selected(
        &mut self,
        model: Option<PlanModel>,
        now: u64,
        chosen: bool,
    ) -> bool {
        let Some(model) = model else {
            return false;
        };
        if self.plan.as_ref() == Some(&model)
            && (!chosen
                || self.current.as_ref().is_some_and(|current| {
                    current.same_model(&model.provider, &model.model, model.variant.as_deref())
                        && current.service_tier == model.service_tier.unwrap_or_default()
                }))
        {
            return false;
        }
        self.record_model_switch(&model.provider, &model.model, now);
        self.current = Some(Choice {
            provider: model.provider.clone(),
            model: model.model.clone(),
            variant: model.variant.clone(),
            service_tier: model.service_tier.unwrap_or_default(),
            at_ms: now,
        });
        self.plan = Some(model);
        true
    }

    /// Record a model the host switched to on its own. A switch to the model already
    /// selected records nothing. Answers whether it recorded one.
    pub fn host_switched(
        &mut self,
        provider: &str,
        model: &str,
        variant: Option<&str>,
        now: u64,
    ) -> bool {
        if self
            .current
            .as_ref()
            .is_some_and(|current| current.same_model(provider, model, variant))
        {
            return false;
        }
        self.record_model_switch(provider, model, now);
        self.current = Some(Choice {
            provider: provider.to_owned(),
            model: model.to_owned(),
            variant: variant.map(str::to_owned),
            service_tier: self.default_tier(),
            at_ms: now,
        });
        self.model_change = None;
        true
    }
}

impl super::Runner {
    /// Whether sessions on `harness` take a selected model (`head_selection`).
    pub(super) fn declares_head_selection(&self, harness: &str) -> bool {
        self.delivery_describe(harness)
            .declares(cortexkit_role_llm_runner::capabilities::HEAD_SELECTION)
    }

    /// Check `plan`'s `plan.model` with the contract's check, asking the host first
    /// whether it can select that model in `directory`. Answers the model to record, or
    /// `None` when the plan names none (or the harness takes no selection). Refuses
    /// before anything is accepted or written.
    ///
    /// Sometimes only the chat's own program knows whether it has the model, and it runs only
    /// once the chat has something to do. The model is taken then, and the start of the program
    /// refuses one that it lacks. Asking the caller to come back later would never end.
    pub(super) async fn check_plan_model(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        plan: &Value,
        harness: &str,
        directory: &str,
        wait_for_account: bool,
    ) -> Result<Option<PlanModel>, Refusal> {
        let describe = self.delivery_describe(harness);
        let route = match named(plan) {
            Some((provider, id)) => {
                let host = self.host_for_harness(harness)?;
                let model = crate::management::OpenModel { provider, id };
                // Which models a host can select says nothing of the session's messages,
                // so this read, like the two below, stays good when messages were stored
                // while it waited (`session_io_host`): only another session record under
                // the same reference makes its answer stale.
                let route = self
                    .session_io_host(session_ref, guard, host.model_route(&model, directory))
                    .await?;
                // A model that no turn could run on, because its provider has no sign-in, say,
                // can't be selected. A missing sign-in is the answer also while the host
                // can't be asked: the same question later wouldn't help. A model that the
                // published list lacks may still be known to the chat's own program.
                let asked = route.is_ok();
                let unavailable = matches!(route, Ok(Some(_)) | Err(ModelsUnknown::Unavailable))
                    && Box::pin(self.model_unavailable_locked(
                        session_ref,
                        guard,
                        &**host,
                        harness,
                        &model,
                    ))
                    .await?
                    .is_some_and(|why| match why {
                        ModelUnavailable::SignInEnded { .. } => !wait_for_account,
                        ModelUnavailable::NotSignedIn => true,
                        ModelUnavailable::Unknown => asked,
                    });
                let route = match route {
                    _ if unavailable => None,
                    // Only the speed is read from the route, so one that isn't the ordinary
                    // speed has to wait until somebody can name it.
                    Err(ModelsUnknown::Unavailable)
                        if host.checks_launch_model(session_ref) && !names_a_speed(plan) =>
                    {
                        Some(String::new())
                    }
                    route => route.map_err(models_unknown)?,
                };
                // Neither can a variant the host can't run the model in.
                route.filter(|_| {
                    named_variant(plan).is_none_or(|variant| host.selects_variant(&model, variant))
                })
            }
            None => None,
        };
        cortexkit_role_llm_runner::head_selection::check_plan(plan, &describe, |_| route)
            .map_err(plan_refusal)
    }

    /// Record a model the host switched to on its own since the runner last asked it for
    /// one, such as a person's pick in an attached terminal. Asked only while none of the
    /// runner's runs is pending or running, since a run's own switch may still be on its
    /// way to the host. A host that can't say which model it uses records nothing.
    pub(super) async fn note_host_switch(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        session: &mut super::SessionRecord,
    ) -> Result<(), Refusal> {
        let Some(handle) = &session.host else {
            return Ok(());
        };
        let host = self.host_for(session).map_err(Refusal::from)?;
        // A send makes this read between runs, when the host may still be handing over the
        // last run's messages. Counting those as a change would refuse the send.
        let Some(current) = self
            .session_io_host(
                session_ref,
                guard,
                host.current_model(&session.key, &handle.id),
            )
            .await?
        else {
            return Ok(());
        };
        if asked_model(session).as_ref() == Some(&current) {
            return Ok(());
        }
        // `asked` is written when a send is admitted, which can be before its run reaches
        // the host: a send that can only join a running turn waits for one, and a queued
        // send waits for the turn ahead of it. The host still running the model of the
        // last turn it took is then no switch of its own.
        let lineage = session.lineage.clone();
        let last_started = self
            .store
            .snapshot(session_ref, |tx| tx.newest_started_run_model(&lineage))?;
        if last_started.as_ref() == Some(&current) {
            session.head_selection.asked = Some(current);
            return Ok(());
        }
        if session.head_selection.host_switched(
            &current.provider,
            &current.model,
            current.variant.as_deref(),
            self.now(),
        ) {
            let tier = session.head_selection.default_tier();
            if !tier.is_standard() {
                let model = crate::management::OpenModel {
                    provider: current.provider.clone(),
                    id: current.model.clone(),
                };
                let wire = self
                    .session_io_host(
                        session_ref,
                        guard,
                        host.model_route(&model, &session.launch.project_root),
                    )
                    .await?
                    .map_err(models_unknown)?;
                let describe = self.delivery_describe(&session.harness);
                let offered = super::service_tier::check;
                if offered(tier, &current.provider, wire.as_deref(), &describe).is_err() {
                    if let Some(choice) = &mut session.head_selection.current {
                        choice.service_tier = ServiceTier::Standard;
                    }
                }
            }
            tracing::info!(target: "runner", session = %session.session, provider = %current.provider, model = %current.model, "the host switched the session's model; it is the selection now");
        }
        session.head_selection.asked = Some(current);
        Ok(())
    }

    /// The model the host switched to on its own that [`Self::note_host_switch`] would record
    /// now, between runs. Only reads.
    pub(super) async fn unnoted_switch(
        &self,
        reference: &str,
        session: &super::SessionRecord,
    ) -> Result<Option<RunModel>, Refusal> {
        let Some(handle) = &session.host else {
            return Ok(None);
        };
        if !self.declares_head_selection(&session.harness)
            || !self
                .store
                .snapshot(reference, |tx| tx.live_runs::<Value>())?
                .is_empty()
        {
            return Ok(None);
        }
        let host = self.host_for(session).map_err(Refusal::from)?;
        let Some(current) = host.current_model(&session.key, &handle.id).await else {
            return Ok(None);
        };
        if asked_model(session).as_ref() == Some(&current) {
            return Ok(None);
        }
        let last_started = self.store.snapshot(reference, |tx| {
            tx.newest_started_run_model(&session.lineage)
        })?;
        Ok((last_started.as_ref() != Some(&current)).then_some(current))
    }

    /// The model a send names for the run it starts, on a harness with head selection,
    /// once the host confirms it can select it in the session's folder.
    pub(super) async fn send_model(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        object: &serde_json::Map<String, Value>,
        session: &super::SessionRecord,
    ) -> Result<Option<RunModel>, Refusal> {
        let (model, variant) = super::send::parse_model(object.get("model"))?;
        let Some(model) = model else {
            return Ok(None);
        };
        let host = self.host_for_harness(&session.harness)?;
        let route = self
            .session_io_host(
                session_ref,
                guard,
                host.model_route(&model, &session.launch.project_root),
            )
            .await?;
        match route {
            Ok(Some(_)) => {}
            Ok(None) => return Err(ModelUnavailable::Unknown.send_refusal(&model)),
            Err(ModelsUnknown::Unavailable) if host.checks_launch_model(session_ref) => {}
            Err(error) => return Err(models_unknown(error)),
        }
        if let Some(variant) = variant.as_deref() {
            check_variant(&**host, &model, variant)?;
        }
        Ok(Some(RunModel {
            provider: model.provider,
            model: model.id,
            variant,
        }))
    }
}

/// Whether `plan` asks for another speed than the ordinary one.
fn names_a_speed(plan: &Value) -> bool {
    let speed = &plan["model"]["service_tier"];
    !speed.is_null() && speed != ServiceTier::Standard.as_str()
}

/// Give the session's new choice to the messages that wait for their turn: it governs every run
/// that hasn't started. A message that names a model of its own keeps it, and so does one that
/// was offered to the host already.
pub(super) fn take_choice(
    tx: &super::store::Tx<'_>,
    session: &super::SessionRecord,
) -> rusqlite::Result<()> {
    let Some(choice) = session.head_selection.current.as_ref() else {
        return Ok(());
    };
    for mut send in tx.live_sends_on::<super::SendRecord>(&session.lineage)? {
        if send.state != super::SendState::Accepted
            || super::selected_turn::tagged(&send)
            || send.model.is_none()
            || send.fields.contains_key("model")
            || tx.delivery_receipt(&send.delivery_id)?.is_some()
        {
            continue;
        }
        let run = tx.run::<super::RunRecord>(&send.run_id)?;
        if run.as_ref().is_some_and(|run| run.state != "pending") {
            continue;
        }
        send.model = Some(choice.run_model());
        tx.put_send(&send.send_id, &send)?;
        if let Some(mut run) = run.filter(|run| run.send_id == send.send_id) {
            run.model.clone_from(&send.model);
            run.requested_tier = super::service_tier::starting(&send, session);
            tx.put_run(&run.run_id, &run)?;
        }
    }
    Ok(())
}

/// The model the runner last asked the host to run `session` on. Until a run asked for one,
/// the host runs the one the session started with.
fn asked_model(session: &super::SessionRecord) -> Option<RunModel> {
    session.head_selection.asked.clone().or_else(|| {
        session.launch.model.as_ref().map(|model| RunModel {
            provider: model.provider.clone(),
            model: model.id.clone(),
            variant: session.launch.variant.clone(),
        })
    })
}

/// The refusal for a `plan.model` the contract's check rejected.
pub(crate) fn plan_refusal(problem: PlanModelProblem) -> Refusal {
    let message = match problem {
        PlanModelProblem::UnsupportedModel => "the plan's model can't be selected on this host",
        PlanModelProblem::UnsupportedTier => "the plan's service tier can't be applied",
        _ => "the plan's model is malformed",
    };
    Refusal::new(errors::INVALID_PARAMS, message, Some(problem.detail()))
}

/// The refusal while the host can't yet say which models it can select: retryable, so
/// the caller asks again once the host knows (a Pi head's Pi has attached, say).
pub(crate) fn models_unknown(error: ModelsUnknown) -> Refusal {
    if let ModelsUnknown::LaunchRefused(reply) = error {
        return super::send::launch_refusal(reply, &[]);
    }
    Refusal::new(
        errors::TRANSIENT,
        "the host can't say yet which models it can select; ask again shortly",
        None,
    )
}

/// The refusal for a head's start naming a model the host can't select.
pub(crate) fn start_model_refusal() -> Refusal {
    Refusal::new(
        errors::INVALID_PARAMS,
        "the model can't be selected on this host",
        Some(
            serde_json::json!({"field": "model", "reason": cortexkit_role_llm_runner::head_selection::UNSUPPORTED_MODEL}),
        ),
    )
}

/// Refuse a send whose model names `variant`, when `host` can't run `model` in it (on
/// Claude Code, an effort level it doesn't name). Nothing is written before.
pub(crate) fn check_variant(
    host: &dyn super::host::Host,
    model: &crate::management::OpenModel,
    variant: &str,
) -> Result<(), Refusal> {
    if host.selects_variant(model, variant) {
        return Ok(());
    }
    Err(variant_refusal("the send's model variant"))
}

/// The refusal of a variant that the host can't run a model in.
pub(crate) fn variant_refusal(named: &str) -> Refusal {
    Refusal::new(
        errors::INVALID_PARAMS,
        &format!("{named} can't be selected on this host"),
        Some(
            serde_json::json!({"field": "model.variant", "reason": cortexkit_role_llm_runner::head_selection::UNSUPPORTED_MODEL}),
        ),
    )
}

/// The variant a raw `plan.model` names, when it names one as a string.
fn named_variant(plan: &Value) -> Option<&str> {
    plan.get("model")?.get("variant")?.as_str()
}

/// The `{provider, model}` a raw `plan.model` names, read before the contract's check so
/// the host can be asked about it first. `None` when it names none, or not as strings;
/// the check then refuses or ignores it.
pub(crate) fn named(plan: &Value) -> Option<(String, String)> {
    let model = plan.get("model")?;
    Some((
        model.get("provider")?.as_str()?.to_owned(),
        model.get("model")?.as_str()?.to_owned(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(model: &str) -> PlanModel {
        PlanModel::new("anthropic", model)
    }

    /// The latest switch wins, from a plan or the host; a plan whose `plan.model` didn't
    /// change records nothing, so it never undoes the host's later switch.
    #[test]
    fn the_latest_recorded_switch_wins() {
        let mut selection = HeadSelection::default();
        assert!(selection.plan_accepted(Some(plan("opus")), 1));
        assert!(selection.host_switched("anthropic", "sonnet", None, 2));
        assert!(!selection.plan_accepted(Some(plan("opus")), 3));
        assert_eq!(selection.current.as_ref().unwrap().model, "sonnet");
        assert!(!selection.plan_accepted(None, 4));
        assert_eq!(selection.current.as_ref().unwrap().model, "sonnet");
        assert!(selection.plan_accepted(Some(plan("haiku")), 5));
        assert_eq!(selection.current.as_ref().unwrap().model, "haiku");
        assert!(!selection.host_switched("anthropic", "haiku", None, 6));
        assert_eq!(selection.current.as_ref().unwrap().at_ms, 5);
    }

    /// A model check the host can't answer yet is refused retryably, never as an
    /// unsupported model, so core asks again instead of dropping its plan change.
    #[test]
    fn a_host_that_cant_say_yet_refuses_retryably() {
        let refused = models_unknown(ModelsUnknown::Unavailable);
        assert_eq!(refused.code, errors::TRANSIENT, "{refused:?}");
        assert_ne!(refused.code, errors::INVALID_PARAMS);
    }
}
