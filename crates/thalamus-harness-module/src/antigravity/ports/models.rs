//! What a request of the agent's goes out on: the runner knows the run's model, and whether a
//! newly picked one waits for the next step.
use std::sync::Weak;

use cortexkit_role_llm_runner::head_selection::PlanModel;
use cortexkit_role_llm_runner::run::RunError;

use super::super::gateway::step_model::{StepModel, StepModels};
use super::super::host::{offered_route, AntigravityHost};
use super::{unavailable, Refusal, Session};
use crate::runner::model_change::{Refused, RequestFailure};
use crate::runner::{ModelRequest, Runner};

pub(super) struct ModelsPort {
    pub(super) runner: Weak<Runner>,
    pub(super) host: Weak<AntigravityHost>,
}

fn unread() -> Refusal {
    unavailable("no_model", "the run's model couldn't be read")
}

impl ModelsPort {
    fn step_model(selection: &PlanModel, trial: bool) -> Result<StepModel, Refusal> {
        Ok(StepModel {
            model: selection.model.clone(),
            route_id: offered_route(selection).map_err(|_| unread())?.to_owned(),
            trial,
        })
    }
}

#[async_trait::async_trait]
impl StepModels for ModelsPort {
    async fn of_request(
        &self,
        session: &Session,
        step: bool,
    ) -> Result<Option<StepModel>, Refusal> {
        let reference = &session.session_ref;
        let runner = self.runner.upgrade().ok_or_else(unread)?;
        let models = || runner.run_models(reference).map_err(|_| unread());
        let Some(now) = models()?.filter(|now| now.run_id == session.run.run_id) else {
            return Ok(None);
        };
        if step && now.changing() {
            // The run's earlier replies are stored first: the model counts from here on.
            let host = self.host.upgrade().ok_or_else(unread)?;
            let entry = host.newest_stored(reference).await.map_err(|_| unread())?;
            let entry = entry.unwrap_or_else(|| now.run_id.clone());
            let named = now.candidates().next();
            let request = runner
                .begin_model_request(
                    reference,
                    &now.run_id,
                    &entry,
                    named,
                    crate::runner::model_change::AnswerSign::Host,
                )
                .await
                .map_err(|_| unread())?;
            match (request, named) {
                (ModelRequest::Provisional, Some(named)) => {
                    return Self::step_model(named, true).map(Some)
                }
                // The pick was taken back just now.
                (ModelRequest::Superseded, _) => {
                    let now = models()?.and_then(|now| now.current).ok_or_else(unread)?;
                    return Self::step_model(&now, false).map(Some);
                }
                _ => {}
            }
        }
        let current = now.current.as_ref();
        current
            .map(|current| Self::step_model(current, false))
            .transpose()
    }

    async fn answered(&self, session: &Session) {
        if let Some(runner) = self.runner.upgrade() {
            runner
                .model_request_answered(&session.session_ref, true)
                .await;
        }
    }

    async fn refused(&self, session: &Session, refused: Option<&RunError>) -> bool {
        let Some(runner) = self.runner.upgrade() else {
            return false;
        };
        let answer = runner
            .model_request_failed(
                &session.session_ref,
                refused
                    .cloned()
                    .map_or(RequestFailure::Unknown, RequestFailure::Refused),
            )
            .await;
        match answer {
            Ok(answer) => matches!(answer, Refused::Back(_)),
            Err(refusal) => {
                tracing::warn!(target: "antigravity", session = %session.session_ref,
                    code = %refusal.code, "a picked model that refused couldn't be taken back");
                false
            }
        }
    }
}
