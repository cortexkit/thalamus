//! What is looked up about a chat before a message to it is judged: whether its project folder
//! is there, and whether a turn can run on its model.
//!
//! A drive or the credential vault can take its time to answer, so both are asked without the
//! chat's lock. The message is refused under the lock, once it is known to be a new one, and
//! before anything of it is stored.

use super::*;
use crate::runner::model_unavailable::{open_model, selected, ModelUnavailable, NamedBy};
use cortexkit_role_llm_runner::delivery_order::Mode;

#[derive(Default)]
pub(super) struct Looks {
    /// The chat's folder, when it isn't there.
    gone_folder: Option<String>,
    /// The model that the message would run on, when no turn can run on it.
    model: Option<(OpenModel, ModelUnavailable)>,
    pub(super) workdir_checked: bool,
}

impl Looks {
    pub(super) fn found_nothing(&self) -> bool {
        self.gone_folder.is_none() && self.model.is_none()
    }

    /// Refuse a message that starts a turn on `model`, when that is the one no turn can run on.
    fn check_model(&self, model: &OpenModel, wait: bool, behind: bool) -> Result<(), Refusal> {
        match &self.model {
            Some((_, ModelUnavailable::SignInEnded { .. })) if wait || behind => Ok(()),
            Some((_, ModelUnavailable::NotSignedIn)) if behind => Ok(()),
            Some((looked, why)) if looked == model => {
                tracing::info!(target: "runner", provider = %model.provider, model = %model.id,
                    reason = why.code(), "a message is refused: no turn can run on its model");
                Err(why.send_refusal(model))
            }
            _ => Ok(()),
        }
    }
}

impl Runner {
    /// [`Self::look_before_send`], boxed here so that a send's own frame never holds its future.
    pub(super) fn look_boxed<'a>(
        &'a self,
        binding: &'a Binding,
        params: &'a Value,
    ) -> Pin<Box<dyn Future<Output = Result<Looks, Refusal>> + Send + 'a>> {
        Box::pin(self.look_before_send(binding, params))
    }

    /// Look up the folder and the model of the chat that `binding` names, for a message with
    /// `params`. A chat's first message is judged by the model it names itself; its launch
    /// looks for the folder.
    async fn look_before_send(&self, binding: &Binding, params: &Value) -> Result<Looks, Refusal> {
        let reference = binding.session_ref()?;
        let session = self.session(&reference)?;
        let (gone_folder, model) = tokio::join!(
            async {
                if self.follows_folder()
                    && session.as_ref().is_some_and(|s| s.launch.scope.is_some())
                {
                    None
                } else {
                    self.gone_folder(session.as_ref()).await
                }
            },
            self.look_for_model(binding, &reference, session.as_ref(), params),
        );
        Ok(Looks {
            gone_folder,
            model: model?,
            workdir_checked: false,
        })
    }

    async fn look_for_model(
        &self,
        binding: &Binding,
        reference: &str,
        session: Option<&SessionRecord>,
        params: &Value,
    ) -> Result<Option<(OpenModel, ModelUnavailable)>, Refusal> {
        // A malformed model, or a harness this module doesn't have, is refused later.
        let Ok((named, _)) = parse_model(params.get("model")) else {
            return Ok(None);
        };
        let harness = session.map_or(binding.harness(), |session| session.harness.as_str());
        let host = match session {
            Some(session) => self.host_for(session).ok(),
            None => self.host_for_harness(harness).ok(),
        };
        let Some(host) = host else {
            return Ok(None);
        };
        let names_none = named.is_none();
        let Some(model) = named.or_else(|| session.and_then(selected)) else {
            return Ok(None);
        };
        let unavailable = async |model: &OpenModel| {
            if params.get(super::super::plan_wait::FIELD) == Some(&Value::Bool(true)) {
                self.account_wait_model(&**host, harness, model)
                    .await
                    .problem()
            } else {
                self.model_unavailable(&**host, harness, model).await
            }
        };
        let Some(why) = unavailable(&model).await else {
            return Ok(None);
        };
        // The person can have picked another model in the program itself. The record learns that
        // only once the message is taken in, and the message then runs on the picked one.
        if let Some(session) = session.filter(|_| names_none) {
            if let Some(picked) = self.unnoted_switch(reference, session).await? {
                let picked = open_model(&picked);
                let why = unavailable(&picked).await;
                return Ok(why.map(|why| (picked, why)));
            }
        }
        Ok(Some((model, why)))
    }

    /// Refuse a new message to `session` that would start a turn in a folder that isn't there
    /// or on a `model` no turn can run on. One that steers a turn that runs (`active`) passes:
    /// that turn started in the folder and on a model of its own. One that only may ride on
    /// that turn's tool results starts a turn of its own when there are none.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn check_looks(
        &self,
        reference: &str,
        session: &SessionRecord,
        looks: &Looks,
        model: Option<&OpenModel>,
        active: bool,
        delivery: &str,
        ordered: Option<&delivery::OrderedSend>,
        wait: bool,
    ) -> Result<(), Refusal> {
        let steers = ordered.map_or(delivery == "steer", |order| {
            order.modes.contains(&Mode::Steer)
        });
        if active && steers {
            return Ok(());
        }
        folder::check(reference, session, looks.gone_folder.as_deref())?;
        let Some(model) = model else { return Ok(()) };
        let behind = matches!(
            looks.model.as_ref(),
            Some((
                _,
                ModelUnavailable::SignInEnded { .. } | ModelUnavailable::NotSignedIn
            ))
        ) && self.store.snapshot(reference, |tx| {
            if super::super::plan_wait::waiting(tx)?.is_some() {
                return Ok(true);
            }
            Ok(tx
                .live_runs_on::<RunRecord>(&session.lineage)?
                .iter()
                .any(RunRecord::is_plan_paused))
        })?;
        looks.check_model(model, wait, behind)
    }

    /// Judge the model that a chat's first request names itself, for the `host` it starts on.
    pub(super) fn check_first_model(
        &self,
        host: &dyn host::Host,
        named_by: &NamedBy,
        model: Option<&OpenModel>,
        looks: &Looks,
        wait: bool,
    ) -> Result<(), Refusal> {
        let Some(model) = model else {
            return Ok(());
        };
        if let NamedBy::Send(model) = named_by {
            looks.check_model(model, wait, false)?;
        }
        if host.serves_provider(&model.provider) {
            return Ok(());
        }
        Err(named_by.unsupported())
    }
}
