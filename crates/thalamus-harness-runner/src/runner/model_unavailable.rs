//! A model that no turn can run on: no key or sign-in is left for its provider, or it is gone
//! from the models the host offers.
//!
//! A message to it is refused before anything of it is stored, so it stays with whoever sent it.
//! One that was accepted before and only now gets its turn ends undelivered with the same cause.
//! Whatever can't be told leaves the message alone: a wrong refusal would stop a chat that works.

use super::*;
use crate::management::OpenModel;
use cortexkit_role_llm_runner::{
    errors::ModelUnavailableDetail, head_selection::PlanModelProblem, run::RunError,
    send::REASON_START_REFUSED,
};
use std::{future::Future, pin::Pin, task::Poll};
use thalamus_harness::ledger::RunModel;

/// Why no turn can run on a model.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelUnavailable {
    /// The credential vault answered, and holds no active key or sign-in for the provider.
    NotSignedIn,
    /// The models that the host offers don't have it.
    Unknown,
}

impl ModelUnavailable {
    fn code(self) -> &'static str {
        match self {
            Self::NotSignedIn => errors::PROVIDER_NOT_SIGNED_IN,
            Self::Unknown => errors::MODEL_UNKNOWN,
        }
    }

    /// What the person reads.
    fn words(self, provider: &str, model: &str) -> String {
        match self {
            Self::NotSignedIn => format!(
                "There is no active key or sign-in for {provider}. Add one, or choose another model."
            ),
            Self::Unknown => format!(
                "The model {model} from {provider} isn't available here. Choose another model."
            ),
        }
    }

    fn detail(provider: &str, model: &str) -> Value {
        json!(ModelUnavailableDetail::new(provider).with_model(model))
    }

    /// The refusal of a message to `model`.
    pub(super) fn refusal(self, model: &OpenModel) -> Refusal {
        let provider = provider_names::fleet_provider(&model.provider);
        Refusal::new(
            self.code(),
            &self.words(provider, &model.id),
            Some(Self::detail(provider, &model.id)),
        )
    }

    /// The end of a run on `model` whose message was accepted and never sent.
    fn run_error(self, model: &OpenModel) -> RunError {
        let provider = provider_names::fleet_provider(&model.provider);
        let words = self.words(provider, &model.id);
        let mut error = RunError::new("permanent", words, self.code()).with_provider(provider);
        error.detail = Some(Self::detail(provider, &model.id));
        error
    }
}

/// Who named the model that a new session's first turn runs on, which decides how a model the
/// host doesn't have is refused.
pub(super) enum NamedBy {
    /// The message itself.
    Send(OpenModel),
    /// The plan that is being admitted with it.
    Plan,
    /// Nobody, or the start of a head without a message.
    Other,
}

impl NamedBy {
    /// The refusal of a model that the host doesn't have.
    pub(super) fn unsupported(&self) -> Refusal {
        match self {
            Self::Send(model) => ModelUnavailable::Unknown.refusal(model),
            Self::Plan => head_selection::plan_refusal(PlanModelProblem::UnsupportedModel),
            Self::Other => head_selection::start_model_refusal(),
        }
    }

    /// The refusal of the start that the host refused with `reply`.
    pub(super) fn launch_refusal(
        &self,
        reply: Value,
        offered: &[(String, Vec<String>)],
    ) -> Refusal {
        if reply["error"] == "unsupported_model" {
            return self.unsupported();
        }
        send::launch_refusal(reply, offered)
    }
}

pub(super) fn open_model(model: &RunModel) -> OpenModel {
    OpenModel {
        provider: model.provider.clone(),
        id: model.model.clone(),
    }
}

/// The model that a turn of `session` runs on when its message names none, as far as the record
/// says: the session's selection, else the model it was started with or the host reported.
pub(super) fn selected(session: &SessionRecord) -> Option<OpenModel> {
    send::starting_model(session, None)
        .as_ref()
        .map(open_model)
        .or_else(|| session.launch.model.clone())
        .or_else(|| session.host_model.clone())
}

impl Runner {
    /// Why no turn on `harness` can run on `model`; `None` when one can, or when nobody can tell.
    ///
    /// The sign-in goes first: a provider without one can lose its models as well, and the
    /// person has to know about the sign-in.
    pub(super) async fn model_unavailable(
        &self,
        host: &dyn host::Host,
        harness: &str,
        model: &OpenModel,
    ) -> Option<ModelUnavailable> {
        if let Some(why) = host.model_unavailable(model).await {
            return Some(why);
        }
        let lacks = self.serves.lacks(harness, &model.provider, &model.id);
        (lacks && !host.offers_model(model)).then_some(ModelUnavailable::Unknown)
    }

    /// [`Self::model_unavailable`], asked with the session's lock held. The answer is mostly
    /// known at once; only when the host has to ask somebody is the lock released meanwhile.
    pub(super) async fn model_unavailable_locked(
        &self,
        session_ref: &str,
        guard: &mut Option<session_lock::SessionGuard>,
        host: &dyn host::Host,
        harness: &str,
        model: &OpenModel,
    ) -> Result<Option<ModelUnavailable>, crate::Error> {
        let mut asked = Box::pin(self.model_unavailable(host, harness, model));
        let at_once = std::future::poll_fn(|cx| Poll::Ready(asked.as_mut().poll(cx))).await;
        match at_once {
            Poll::Ready(why) => Ok(why),
            Poll::Pending => self.session_io_host(session_ref, guard, asked).await,
        }
    }

    /// [`Self::model_at_run_start`], boxed here so that the caller's frame never holds its future.
    pub(super) fn model_at_run_start_boxed<'a>(
        &'a self,
        session_ref: &'a str,
        guard: &'a mut Option<session_lock::SessionGuard>,
        session: &'a SessionRecord,
        send: &'a SendRecord,
    ) -> Pin<Box<dyn Future<Output = Result<bool, Refusal>> + Send + 'a>> {
        Box::pin(self.model_at_run_start(session_ref, guard, session, send))
    }

    /// Whether the run that `send` starts can run on its model still. If it can't, the run ends
    /// here, before its message reaches the host; the messages behind it are judged when their
    /// own turn comes. A send that starts no run of its own is let through.
    async fn model_at_run_start(
        &self,
        session_ref: &str,
        guard: &mut Option<session_lock::SessionGuard>,
        session: &SessionRecord,
        send: &SendRecord,
    ) -> Result<bool, Refusal> {
        let own_run = || {
            self.store.snapshot(session_ref, |tx| {
                let run = tx.run_state::<RunRecord>(&send.run_id)?;
                Ok(run.filter(|run| run.state == "pending" && run.send_id == send.send_id))
            })
        };
        let Some(run) = own_run()? else {
            return Ok(true);
        };
        let model = run.model.as_ref().map(open_model);
        let Some(model) = model.or_else(|| selected(session)) else {
            return Ok(true);
        };
        let host = self.host_for(session)?.clone();
        let asked = self
            .model_unavailable_locked(session_ref, guard, &*host, &session.harness, &model)
            .await;
        let why = match asked {
            Ok(Some(why)) => why,
            Ok(None) => return Ok(true),
            // The session changed while the host was asked: the next pass asks again.
            Err(error) if io_phase::stale(&error) => {
                self.wake.notify_one();
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        };
        // The message can have been taken back or started while the host was asked.
        let waits = self.store.snapshot(session_ref, |tx| {
            Ok(tx.send::<SendRecord>(&send.send_id)?.is_some_and(|stored| {
                stored.state == SendState::Accepted
                    && stored.delivery_id == send.delivery_id
                    && stored.delivered.is_none()
            }))
        })?;
        if !waits || own_run()?.is_none() {
            return Ok(false);
        }
        tracing::info!(target: "runner", session = %session_ref, run = %run.run_id,
            provider = %model.provider, model = %model.id, ?why,
            "a waiting message ends undelivered: no turn can run on its model any more");
        let error = why.run_error(&model);
        self.end_run_before_delivery(session_ref, &run.run_id, REASON_START_REFUSED, error)?;
        self.wake.notify_one();
        Ok(false)
    }
}
