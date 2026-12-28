//! The model of each step. The agent names the model that its process was started with, and the
//! gateway sends the step to the model that the run has by now. A newly picked one takes the
//! next step; when it can't answer that first step at all, the same step goes out on the
//! earlier model, and the agent never hears of it.
use async_trait::async_trait;
use cortexkit_role_llm_runner::run::RunError;

use super::{Refusal, RunBinding, Session};

/// What a step goes out on.
#[derive(Clone, Debug, PartialEq)]
pub struct StepModel {
    pub model: String,
    pub route_id: String,
    /// The first step of a newly picked model: until it is answered, the run can go back to
    /// its earlier one.
    pub trial: bool,
}

#[async_trait]
pub trait StepModels: Send + Sync {
    /// The model that a request of the session's run goes out on, or `None` for the one that
    /// the run was registered with. `step`: the request is a model step of the chat itself,
    /// so a waiting model takes it.
    async fn of_request(&self, session: &Session, step: bool)
        -> Result<Option<StepModel>, Refusal>;

    /// The newly picked model began to answer its first step.
    async fn answered(&self, session: &Session);

    /// It won't. `refused` is the error when it proves that Google did nothing for the step.
    /// Answers whether the run has its earlier model back.
    async fn refused(&self, session: &Session, refused: Option<&RunError>) -> bool;
}

impl StepModel {
    /// `session` for a request on this model.
    pub(super) fn of(&self, session: &Session) -> Session {
        Session {
            session_ref: session.session_ref.clone(),
            run: RunBinding {
                model: self.model.clone(),
                route_id: self.route_id.clone(),
                ..session.run.clone()
            },
        }
    }
}
