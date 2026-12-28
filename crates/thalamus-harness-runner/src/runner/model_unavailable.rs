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
use std::{future::Future, pin::Pin};
use thalamus_harness::ledger::RunModel;

/// Why no turn can run on a model.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ModelUnavailable {
    /// The credential vault answered, and holds no active key or sign-in for the provider.
    NotSignedIn,
    /// There is no active login, but a person can renew one that the host uses.
    SignInEnded { on: Option<String> },
    /// The models that the host offers don't have it.
    Unknown,
}

/// What a host could confirm about the login needed for a model.
pub enum ModelLogin {
    Available,
    Unverified,
    Unavailable(ModelUnavailable),
    /// Preserve the ordinary-send refusal, but don't end a stored wait on an incomplete list.
    IncompleteListing,
}

impl ModelLogin {
    /// Outside a stored sign-in wait, a vault that cannot answer is not a refusal.
    pub fn problem(self) -> Option<ModelUnavailable> {
        match self {
            Self::Unavailable(why) => Some(why),
            Self::IncompleteListing => Some(ModelUnavailable::NotSignedIn),
            Self::Available | Self::Unverified => None,
        }
    }
}

impl ModelUnavailable {
    pub(super) fn cause(&self, provider: &str, model: &str) -> Option<super::causes::RunnerCause> {
        use super::causes::{RunnerCause, Thing};
        let provider = Thing::new(provider).ok();
        Some(match self {
            Self::NotSignedIn => RunnerCause::NoSignIn {
                provider: provider?,
            },
            Self::SignInEnded { .. } => RunnerCause::SignInEnded { provider },
            Self::Unknown => RunnerCause::ModelMissing {
                model: Thing::new(model).ok()?,
                provider,
            },
        })
    }

    pub(super) fn code(&self) -> &'static str {
        match self {
            Self::NotSignedIn | Self::SignInEnded { .. } => errors::PROVIDER_NOT_SIGNED_IN,
            Self::Unknown => errors::MODEL_UNKNOWN,
        }
    }

    /// What the person reads.
    fn words(&self, provider: &str, model: &str) -> String {
        match self {
            Self::NotSignedIn | Self::SignInEnded { .. } => format!(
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
    pub(super) fn refusal(&self, model: &OpenModel) -> Refusal {
        let provider = provider_names::fleet_provider(&model.provider);
        Refusal::new(
            self.code(),
            &self.words(provider, &model.id),
            Some(Self::detail(provider, &model.id)),
        )
    }

    pub(super) fn send_refusal(&self, model: &OpenModel) -> Refusal {
        let refusal = self.refusal(model);
        if super::causes::enabled() {
            let provider = provider_names::fleet_provider(&model.provider);
            if let Some(cause) = self.cause(provider, &model.id) {
                return refusal.with_cause(cause, Some(cortexkit_causes::Started::NO.into()));
            }
        }
        refusal
    }

    /// The end of a run on `model` whose message was accepted and never sent.
    fn run_error(self, model: &OpenModel) -> RunError {
        let provider = provider_names::fleet_provider(&model.provider);
        let words = self.words(provider, &model.id);
        let mut error = RunError::new("permanent", words, self.code()).with_provider(provider);
        error.detail = Some(Self::detail(provider, &model.id));
        if let Some(cause) = self.cause(provider, &model.id) {
            super::causes::set_unstarted_error(&mut error, cause);
        }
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
            Self::Send(model) => ModelUnavailable::Unknown.send_refusal(model),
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

    /// An opted-in wait can't make a removed model come back. A catalog that doesn't list the
    /// provider at all says nothing about the model, so a sign-in may still help in that case.
    pub(super) async fn account_wait_model(
        &self,
        host: &dyn host::Host,
        harness: &str,
        model: &OpenModel,
    ) -> ModelLogin {
        if self.serves.lacks(harness, &model.provider, &model.id) && !host.offers_model(model) {
            ModelLogin::Unavailable(ModelUnavailable::Unknown)
        } else {
            host.model_login(model).await
        }
    }

    /// Ask whether a model can start a send. Release the session lock before asking a host,
    /// even when the answer may be cached.
    pub(super) async fn model_unavailable_locked(
        &self,
        session_ref: &str,
        guard: &mut Option<session_lock::SessionGuard>,
        host: &dyn host::Host,
        harness: &str,
        model: &OpenModel,
    ) -> Result<Option<ModelUnavailable>, crate::Error> {
        self.session_io_host(
            session_ref,
            guard,
            Box::pin(self.model_unavailable(host, harness, model)),
        )
        .await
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
        let model = if send.wait_for_account {
            send.model.as_ref()
        } else {
            run.model.as_ref()
        }
        .map(open_model);
        let Some(model) = model.or_else(|| selected(session)) else {
            return Ok(true);
        };
        let host = self.host_for(session)?.clone();
        let revision = self.account_availability_revision();
        let asked = if send.wait_for_account {
            self.session_io_host(
                session_ref,
                guard,
                Box::pin(self.account_wait_model(&*host, &session.harness, &model)),
            )
            .await
        } else {
            self.model_unavailable_locked(session_ref, guard, &*host, &session.harness, &model)
                .await
                .map(|why| why.map_or(ModelLogin::Available, ModelLogin::Unavailable))
        };
        if send.wait_for_account && revision != self.account_availability_revision() {
            self.wake.notify_one();
            return Ok(false);
        }
        if send.wait_for_account
            && (self.held(session_ref)
                || self.stops_everything(session_ref)
                || self.delivery_offer_in_flight(&send.delivery_id)
                || self.expire_account_send(session_ref, send)?)
        {
            return Ok(false);
        }
        if send.wait_for_account
            && !self.store.snapshot(session_ref, |tx| {
                Ok(tx
                    .send::<SendRecord>(&send.send_id)?
                    .is_some_and(|latest| latest.model == send.model))
            })?
        {
            self.wake.notify_one();
            return Ok(false);
        }
        let why = match asked {
            Ok(ModelLogin::Unavailable(why)) => why,
            Ok(ModelLogin::Available) => return Ok(true),
            Ok(ModelLogin::Unverified) => {
                return Ok(!self.keep_unverified_sign_in(session_ref, send)?)
            }
            Ok(ModelLogin::IncompleteListing) => {
                if self.keep_unverified_sign_in(session_ref, send)? {
                    return Ok(false);
                }
                ModelUnavailable::NotSignedIn
            }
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
        if send.wait_for_account {
            if let ModelUnavailable::SignInEnded { on } = why {
                self.wait_for_sign_in(session_ref, send, on)?;
                return Ok(false);
            }
        }
        tracing::info!(target: "runner", session = %session_ref, run = %run.run_id,
            provider = %model.provider, model = %model.id, reason = why.code(),
            "a waiting message ends undelivered: no turn can run on its model any more");
        let error = why.run_error(&model);
        self.end_run_before_delivery(session_ref, &run.run_id, REASON_START_REFUSED, error)?;
        self.wake.notify_one();
        Ok(false)
    }
}
