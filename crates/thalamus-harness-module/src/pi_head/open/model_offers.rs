//! What the model of a step's request is to its run, when the turn takes another model
//! ([`crate::runner::model_change`]).
use super::*;
use crate::runner::model_change::{Refused, RequestFailure};

impl Endpoint {
    /// What a model request of the session is, by the model it names. The first one on an
    /// offered model makes that model the run's. `Superseded`: the model isn't the run's
    /// any more, Pi has the right one again, and the request isn't to be sent.
    pub(super) async fn model_of_request(
        &self,
        reference: &str,
        value: &Value,
    ) -> Result<ModelRequest, &'static str> {
        let Some(models) = self
            .runner
            .run_models(reference)
            .map_err(|_| "shim_unavailable")?
        else {
            return Ok(ModelRequest::Unchanged);
        };
        if !models.changing() && !self.host.offers.any(reference, &models.run_id).await {
            return Ok(ModelRequest::Unchanged);
        }
        let (Some(rpc), Some(sent)) = (self.host.rpc_for(reference), value.get("selected")) else {
            return Ok(ModelRequest::Unchanged);
        };
        let mut named = None;
        for selection in models.candidates() {
            let provider = rpc
                .native_provider(&selection.provider, &selection.model)
                .await;
            // A selection without a level runs at the one Pi's settings give the model.
            let level = selection.variant.as_deref();
            if sent["provider"] == provider
                && sent["model"] == selection.model.as_str()
                && level.is_none_or(|level| sent["level"] == level)
            {
                named = Some(selection);
                break;
            }
        }
        // The newest entry is the request's prompt or the last result it carries.
        let step = self
            .runner
            .newest_entry(reference)
            .map_err(|_| "shim_unavailable")?
            .unwrap_or_else(|| models.run_id.clone());
        let request = self
            .runner
            .begin_model_request(
                reference,
                &models.run_id,
                &step,
                named,
                crate::runner::model_change::AnswerSign::Messages,
            )
            .await
            .map_err(|_| "shim_unavailable")?;
        if request == ModelRequest::Superseded {
            tracing::info!(target: "pi_head", session = %reference, run = %models.run_id,
                "a request was built for a model that isn't the turn's any more; it isn't sent");
            if let Some(current) = &models.current {
                self.host
                    .switch_model(reference, current)
                    .await
                    .map_err(|_| "shim_unavailable")?;
            }
        }
        Ok(request)
    }

    /// The first request of a newly picked model failed before any answer, with `message`
    /// as Pi writes it. Answers whether the turn has its earlier model again, so that Pi is
    /// to send the request anew.
    pub(super) async fn failed_model_step(
        &self,
        reference: &str,
        message: &str,
    ) -> Result<Value, &'static str> {
        let failure = match crate::runner::read::pi_host_error(message) {
            Some(error) if error.provider_code == crate::routing::AUTH_REQUIRED => {
                RequestFailure::Refused(error)
            }
            Some(error) => RequestFailure::of_status(error.status, error),
            None => RequestFailure::Unknown,
        };
        let answer = self
            .runner
            .model_request_failed(reference, failure)
            .await
            .map_err(|_| "shim_unavailable")?;
        Ok(json!({"retry": matches!(answer, Refused::Back(_))}))
    }
}
