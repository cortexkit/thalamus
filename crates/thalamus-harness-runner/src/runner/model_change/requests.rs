//! What a host tells the runner of its main model requests while the run's model changes:
//! which selection a request goes out on, that it was answered, or that it was refused.

use cortexkit_role_llm_runner::head_selection::PlanModel;
use cortexkit_role_llm_runner::run::RunError;
use serde_json::Value;

use crate::bridge::shim_v4::{Batch, EventBatch};

use super::super::model_change_costs::{choice_of, run_selection};
use super::super::store::entry_codec;
use super::super::{Refusal, Runner, SessionRecord};
use super::{ModelRequest, Stage};

/// The selections that a request of the running run can go out on.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RunModels {
    pub run_id: String,
    pub current: Option<PlanModel>,
    /// Handed to the host for the next request.
    pub offered: Option<PlanModel>,
    /// What the run goes back to when the first request on `current` is refused.
    pub previous: Option<PlanModel>,
}

impl RunModels {
    /// Whether the run's model is being changed.
    pub fn changing(&self) -> bool {
        self.offered.is_some() || self.previous.is_some()
    }

    /// The selections in the order in which a host compares the model of a request with
    /// them. The offered one is first: with another speed alone, it has the same name as
    /// the run's own.
    pub fn candidates(&self) -> impl Iterator<Item = &PlanModel> {
        [&self.offered, &self.current, &self.previous]
            .into_iter()
            .flatten()
    }
}

/// Where the runner learns that the model answers a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AnswerSign {
    /// The host sees the provider's answer itself and tells ([`Runner::model_request_answered`]).
    Host,
    /// The first live frame or stored reply of the request shows it.
    Messages,
}

/// A first request on a new model that has no answer yet.
#[derive(Clone, Debug)]
pub(super) struct Trial {
    run_id: String,
    step: String,
    sign: AnswerSign,
}

/// How a refused first request ended.
#[derive(Clone, Debug, PartialEq)]
pub enum Refused {
    /// The run has this selection again, and the host sends the step again on it.
    Back(PlanModel),
    /// The run stays on the model that refused.
    Stays,
}

impl Runner {
    /// The running run's selections, or `None` when no run of the session can change its
    /// model.
    pub fn run_models(&self, reference: &str) -> Result<Option<RunModels>, crate::Error> {
        if !self.takes_mid_run_model() {
            return Ok(None);
        }
        Ok(self.admitted_run(reference)?.map(|run| {
            let (offered, previous) = match run.model_change.as_ref().map(|open| &open.stage) {
                Some(Stage::Offered { .. }) => (
                    run.model_change
                        .as_ref()
                        .map(|open| open.offer.selection.clone()),
                    None,
                ),
                Some(Stage::FirstRequest { previous, .. }) => {
                    (None, Some(previous.selection.clone()))
                }
                _ => (None, None),
            };
            RunModels {
                current: run_selection(&run),
                offered,
                previous,
                run_id: run.run_id,
            }
        }))
    }

    /// Names the model, effort and speed that the running run's next request goes out on, or
    /// `None` when no run of the session can change its model.
    ///
    /// A sign-in plugin that keeps one account for a whole turn compares this name before each
    /// request and asks for an account again when it differs from the one it last asked with.
    /// The name doesn't include the run, because the plugin asks at the start of every turn
    /// anyway.
    pub fn account_choice(&self, reference: &str) -> Result<Option<String>, crate::Error> {
        if !self.takes_mid_run_model() {
            return Ok(None);
        }
        Ok(self.admitted_run(reference)?.as_ref().and_then(choice_of))
    }

    /// A main request of the run goes out on `selection`, one of [`Self::run_models`], or on
    /// a model that is none of them (`None`). `step` names the request; a retry of the same
    /// request has the same name. The first request on an offered selection makes it the
    /// run's.
    pub async fn begin_model_request(
        &self,
        reference: &str,
        run_id: &str,
        step: &str,
        selection: Option<&PlanModel>,
        sign: AnswerSign,
    ) -> Result<ModelRequest, Refusal> {
        let request = match selection {
            Some(selection) => {
                Box::pin(self.commit_run_model(reference, run_id, step, selection)).await?
            }
            None => ModelRequest::Superseded,
        };
        let mut trials = self.model_change_flights.trials.lock().unwrap();
        if request == ModelRequest::Provisional {
            trials.insert(
                reference.to_owned(),
                Some(Trial {
                    run_id: run_id.to_owned(),
                    step: step.to_owned(),
                    sign,
                }),
            );
        } else {
            trials.insert(reference.to_owned(), None);
        }
        Ok(request)
    }

    /// The model answers the run's newest request. Called with each live frame, tool call
    /// and stored reply before it's shown, so it only looks at memory unless that request is
    /// the first one on a new model.
    pub async fn model_request_answered(&self, reference: &str) {
        let Some(Trial { run_id, step, .. }) = self.trial(reference) else {
            return;
        };
        // Boxed, as the other calls into the change here: a host awaits this deep inside its
        // own handling of a frame or a batch.
        match Box::pin(self.confirm_run_model(reference, &run_id, &step)).await {
            Ok(_) => self.forget_trial(reference, &step),
            // The next frame, or the stored reply, settles it.
            Err(error) => tracing::warn!(target: "runner", session_ref = reference,
                code = error.code, "could not settle the first request on the new model"),
        }
    }

    /// [`Self::model_request_answered`] for the replies that `batch` stores.
    pub(in crate::runner) async fn stored_model_answer(&self, reference: &str, batch: &Batch) {
        if batch.historical || !self.shown_by_messages(reference) {
            return;
        }
        let Some(codec) = self
            .session(reference)
            .ok()
            .flatten()
            .and_then(|session| entry_codec::for_session(&session).ok())
        else {
            return;
        };
        let newest = batch.messages.iter().rev().find_map(|message| {
            let entry = codec.decode(&message.message);
            // A host can hand over an earlier reply once more, as after a rewrite of its file.
            (entry.role == Some("assistant")
                && !self.holds_message(reference, &message.mid).unwrap_or(true))
            .then_some(!entry.run_facts.errored)
        });
        // A reply that failed settles nothing by itself: the host says how it failed
        // ([`Self::model_request_failed`]).
        if newest == Some(true) {
            self.model_request_answered(reference).await;
        }
    }

    /// Called with live frames before readers get them: a frame with something of the
    /// answer settles the first request on a new model. What comes before that, a reply's
    /// start, waits here, since the provider can still refuse the request, and readers hear
    /// of the new model before anything of its reply. Answers whether `batch` holds
    /// something to show now.
    pub(in crate::runner) async fn show_after_model_change(
        &self,
        reference: &str,
        batch: &mut EventBatch,
    ) -> bool {
        if self.shown_by_messages(reference) {
            if batch.batch.iter().any(answers) {
                self.model_request_answered(reference).await;
            } else {
                self.model_change_flights
                    .unshown
                    .lock()
                    .unwrap()
                    .entry(reference.to_owned())
                    .or_default()
                    .append(&mut batch.batch);
                return batch.gap;
            }
        }
        if let Some(held) = self
            .model_change_flights
            .unshown
            .lock()
            .unwrap()
            .remove(reference)
        {
            batch.batch.splice(..0, held);
        }
        true
    }

    /// Whether the newest request is on trial and its frames and replies show the answer.
    fn shown_by_messages(&self, reference: &str) -> bool {
        self.trial(reference)
            .is_some_and(|trial| trial.sign == AnswerSign::Messages)
    }

    /// Whether the newest request is the first one on a new model and has no answer yet.
    pub fn on_trial(&self, reference: &str) -> bool {
        self.trial(reference).is_some()
    }

    fn trial(&self, reference: &str) -> Option<Trial> {
        if !self.takes_mid_run_model() {
            return None;
        }
        if let Some(known) = self
            .model_change_flights
            .trials
            .lock()
            .unwrap()
            .get(reference)
        {
            return known.clone();
        }
        // The first look since the module started: a request may have gone out before.
        let stored = self.admitted_run(reference).ok()?.and_then(|run| {
            match run.model_change.as_ref().map(|open| &open.stage) {
                Some(Stage::FirstRequest {
                    step: Some(step), ..
                }) => Some(Trial {
                    run_id: run.run_id.clone(),
                    step: step.clone(),
                    sign: AnswerSign::Messages,
                }),
                _ => None,
            }
        });
        let mut trials = self.model_change_flights.trials.lock().unwrap();
        trials.entry(reference.to_owned()).or_insert(stored).clone()
    }

    /// The first request on a new model failed before any answer. When the provider did
    /// nothing for it, the runner takes the run back. Otherwise only a change that the runner
    /// has taken back by itself counts, for example because the request got no account.
    pub async fn model_request_failed(
        &self,
        reference: &str,
        failure: RequestFailure,
    ) -> Result<Refused, Refusal> {
        let Some(Trial { run_id, step, .. }) = self.trial(reference) else {
            return Ok(Refused::Stays);
        };
        let unknown = matches!(failure, RequestFailure::Unknown);
        let refused = match failure {
            RequestFailure::Refused(error) => Some(error),
            RequestFailure::Busy(error) => self.busy_too_often(reference, &step).then_some(error),
            RequestFailure::Unknown => None,
        };
        if let Some(error) = refused {
            let back =
                Box::pin(self.reject_run_model_error(reference, &run_id, &step, &error)).await?;
            if let Some(selection) = back {
                self.forget_trial(reference, &step);
                return Ok(Refused::Back(selection));
            }
        }
        Ok(match self.run_models(reference).map_err(Refusal::from)? {
            Some(RunModels {
                run_id: running,
                current: Some(current),
                previous: None,
                ..
            }) if running == run_id => {
                self.forget_trial(reference, &step);
                Refused::Back(current)
            }
            _ => {
                // The new model may have done the work, so the run stays with it from here on.
                if unknown {
                    self.model_request_answered(reference).await;
                }
                Refused::Stays
            }
        })
    }

    /// Wait until the runner has decided whether a running turn takes the model that was
    /// picked for its next request, and has told the host. A tool's result waits here, because
    /// the host builds that request as soon as it has the result.
    pub(crate) async fn model_choice_settled(&self, reference: &str) {
        const LONGEST: std::time::Duration = std::time::Duration::from_secs(8);
        let under_way = || {
            self.model_change_flights
                .passes
                .lock()
                .unwrap()
                .contains_key(reference)
        };
        let start = tokio::time::Instant::now();
        while under_way() && self.choice_undecided(reference) {
            if start.elapsed() > LONGEST {
                tracing::warn!(target: "runner", session_ref = reference,
                    "no answer yet whether the picked model can work; the turn goes on without it");
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// The session's newest stored message, which names a request of a host that takes its
    /// journal in before each one.
    pub fn newest_entry(&self, reference: &str) -> Result<Option<String>, crate::Error> {
        self.store.snapshot(reference, |tx| {
            let Some(session) = tx.session::<SessionRecord>()? else {
                return Ok(None);
            };
            tx.newest_host_mid(&session.lineage)
        })
    }

    /// Whether the provider was too busy for the request at `step` often enough that the run
    /// goes on with its earlier model. The host tries again until then.
    fn busy_too_often(&self, reference: &str, step: &str) -> bool {
        let mut busy = self.model_change_flights.busy.lock().unwrap();
        let (counted, times) = busy.entry(reference.to_owned()).or_default();
        if counted != step {
            (*counted, *times) = (step.to_owned(), 0);
        }
        *times += 1;
        *times >= BUSY_TRIES
    }

    fn forget_trial(&self, reference: &str, step: &str) {
        let mut trials = self.model_change_flights.trials.lock().unwrap();
        if let Some(trial) = trials.get_mut(reference) {
            if trial.as_ref().is_some_and(|trial| trial.step == step) {
                *trial = None;
            }
        }
    }
}

/// How often a newly picked model's provider can be too busy for its first request.
const BUSY_TRIES: u32 = 3;

/// How the first request of a newly picked model failed.
pub enum RequestFailure {
    /// The provider read it and didn't take it, or it never went out: nothing was done and
    /// nothing is charged.
    Refused(RunError),
    /// The provider turned it away for now.
    Busy(RunError),
    /// Nobody knows what became of it.
    Unknown,
}

impl RequestFailure {
    /// What an answer with `status` says of its request, and `error` of the run.
    pub fn of_status(status: Option<u16>, error: RunError) -> Self {
        match status {
            Some(503 | 529) => Self::Busy(error),
            Some(408) => Self::Unknown,
            Some(400..=499) => Self::Refused(error),
            _ => Self::Unknown,
        }
    }
}

/// Whether a live frame shows something of a model's answer.
fn answers(frame: &Value) -> bool {
    let kind = frame["event"]["type"].as_str().or(frame["kind"].as_str());
    matches!(
        kind,
        Some(
            "text_delta"
                | "reasoning_delta"
                | "tool_input_delta"
                | "tool_started"
                | "block_started"
        )
    )
}
