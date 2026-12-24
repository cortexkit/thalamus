//! `reasoning_mode: "persistent"` of a send (llm-runner contract 9.3.7): the model works
//! against a deadline of a day instead of with a chosen effort. It holds for the run that
//! the send starts, and for no other.
//!
//! Only OpenCode 2 from 2.6.0 on can ask for it, and only with an OpenAI API key: its driver
//! writes the request, offers OpenAI's own clock and sends the model's timing items back
//! with the history. With a ChatGPT sign-in, OpenAI leaves the clock, the deadline and its
//! renewal to the program that sends the requests, and OpenCode serves none of them. So a send is taken when the harness's program, the model's route and the model
//! catalog all allow it, and refused before anything is stored otherwise.
use super::{host, session_lock::SessionGuard, Refusal, Runner, SessionRecord};
use crate::management::OpenModel;
use cortexkit_role_llm_runner::{
    errors::provider_codes,
    run::RunError,
    send::{ReasoningModeProblem, SendRequest},
};
use serde_json::{Map, Value};
use thalamus_harness::ledger::RunModel;

pub(super) const FIELD: &str = "reasoning_mode";
pub(super) const PERSISTENT: &str = "persistent";
/// The catalog's word on the model at the provider that serves it.
pub(super) const SUPPORTED: &str = "capability.persistent_reasoning";
/// How [`host::Host::model_route`] names the way to a model through an OpenAI API key.
const ROUTE: &str = "openai.responses";
/// What OpenAI calls the end of a reply that it cut at the deadline.
pub(super) const DEADLINE_EXCEEDED: &str = "reasoning_deadline_exceeded";

/// Whether a run's error says that OpenAI cut the reply at the deadline. The reply itself was
/// received whole, so its harness reports a turn that went well and asks for no other reply.
pub(super) fn cut_the_reply(error: &RunError) -> bool {
    error.provider_code == provider_codes::REASONING_DEADLINE
}

pub(super) fn requested(object: &Map<String, Value>) -> bool {
    object.get(FIELD).and_then(Value::as_str) == Some(PERSISTENT)
}

fn refusal(problem: ReasoningModeProblem) -> Refusal {
    let message = match problem {
        ReasoningModeProblem::WithEffort => "a send names a reasoning mode or an effort, not both",
        ReasoningModeProblem::ToolsDisabled => {
            "persistent reasoning needs the provider's clock, and this session has no tools"
        }
        _ => "this runner does not serve the requested reasoning mode",
    };
    Refusal::new(problem.code(), message, Some(problem.detail()))
}

fn unsupported() -> Refusal {
    refusal(ReasoningModeProblem::Unsupported(
        PERSISTENT.to_owned().into(),
    ))
}

impl Runner {
    /// Whether the harness's installed program can ask a model for persistent reasoning.
    pub(super) async fn serves_persistent_reasoning(&self, harness: &str) -> bool {
        match self.hosts.get(harness) {
            Some(host) => host.sends_persistent_reasoning().await,
            None => false,
        }
    }

    /// What a send's own members say about its reasoning mode, before anything is read or
    /// written for it.
    pub(super) async fn check_reasoning_mode(
        &self,
        harness: &str,
        params: &Value,
    ) -> Result<(), Refusal> {
        let Some(mode) = params.get(FIELD) else {
            return Ok(());
        };
        let mode = mode.as_str().ok_or_else(|| Refusal::invalid(FIELD))?;
        let effort = params["model"]["variant"]
            .as_str()
            .is_some_and(|variant| !variant.is_empty());
        let declared = mode == PERSISTENT && self.serves_persistent_reasoning(harness).await;
        let no_tools = params["tools"].as_array().is_some_and(Vec::is_empty);
        SendRequest::new("", "")
            .with_reasoning_mode(mode.to_owned().into())
            .check_reasoning_mode(effort, declared, true, no_tools)
            .map_err(refusal)
    }

    /// Refuse a persistent run on a model that doesn't take the mode where it is served, or
    /// in a session without tools. A model the catalog doesn't answer for counts as one that
    /// doesn't.
    pub(super) async fn check_persistent_model(
        &self,
        session_ref: &str,
        guard: &mut Option<SessionGuard>,
        host: &dyn host::Host,
        directory: &str,
        model: Option<&OpenModel>,
        no_tools: bool,
    ) -> Result<(), Refusal> {
        if no_tools {
            return Err(refusal(ReasoningModeProblem::ToolsDisabled));
        }
        let configured = match model {
            Some(_) => None,
            None => host.configured_model(),
        };
        let model = model.or(configured.as_ref()).ok_or_else(unsupported)?;
        let route = self
            .session_io_host(session_ref, guard, host.model_route(model, directory))
            .await?
            .map_err(super::head_selection::models_unknown)?;
        if route.as_deref() != Some(ROUTE) {
            return Err(unsupported());
        }
        let catalog = self.effort_catalog.get().ok_or_else(unsupported)?;
        let takes = self
            .session_io_host(
                session_ref,
                guard,
                catalog.takes_persistent_reasoning(&model.provider, &model.id),
            )
            .await?;
        takes.then_some(()).ok_or_else(unsupported)
    }

    /// [`Self::check_persistent_model`] for a send to a session that exists, with the model
    /// that its run gets.
    pub(super) async fn persistent_follow(
        &self,
        session_ref: &str,
        guard: &mut Option<SessionGuard>,
        session: &SessionRecord,
        named: Option<RunModel>,
    ) -> Result<Option<RunModel>, Refusal> {
        let run_model = super::send::starting_model(session, named.as_ref());
        let model = run_model.as_ref().map(|model| OpenModel {
            provider: model.provider.clone(),
            id: model.model.clone(),
        });
        let model = model
            .as_ref()
            .or(session.host_model.as_ref())
            .or(session.launch.model.as_ref());
        self.check_persistent_model(
            session_ref,
            guard,
            self.host_for_harness(&session.harness)?.as_ref(),
            &session.launch.project_root,
            model,
            session.launch.no_tools,
        )
        .await?;
        Ok(run_model)
    }
}
