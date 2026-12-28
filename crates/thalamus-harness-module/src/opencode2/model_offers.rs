//! Another model in the middle of a turn. OpenCode reads a session's model before each
//! model request, its own retries included, so switching the session's model offers it for
//! the next request and touches none that is under way. The request itself then says which
//! model it was built for ([`Endpoint::model_of_request`]).
use super::*;
use crate::runner::model_change::{ModelRequest, Refused, RequestFailure};
use cortexkit_role_llm_runner::head_selection::PlanModel;

impl Opencode2Host {
    /// Make `selection` the model of every later request of the session.
    pub(super) async fn switch_model(
        &self,
        reference: &str,
        selection: &PlanModel,
    ) -> Result<(), crate::runner::Refusal> {
        let gone = |why: &str| crate::runner::Refusal::new("host_unavailable", why, None);
        let (session, directory) = self
            .attached
            .lock()
            .unwrap()
            .by_reference(reference)
            .map(|attached| (attached.session.clone(), attached.directory.clone()))
            .ok_or_else(|| gone("the chat isn't open in OpenCode"))?;
        let wanted = self.native_selection(selection, &directory).await;
        let (client, place) = self
            .client_for_handover()
            .await
            .map_err(|_| gone("the OpenCode server can't be reached"))?;
        client
            .switch_model_in(&place, &session.0, wanted)
            .await
            .map_err(|error| gone(&format!("the model couldn't be switched: {error}")))
    }

    /// `selection` as OpenCode names it, with the server's own provider name.
    async fn native_selection(&self, selection: &PlanModel, directory: &str) -> Value {
        let fleet = OpenModel {
            provider: selection.provider.clone(),
            id: selection.model.clone(),
        };
        let native = match self.native_model(&fleet, directory).await {
            Ok(native) => native,
            Err(_) => crate::runner::provider_names::native_by_id(fleet),
        };
        model_ref(Some(&native), selection.variant.as_deref()).expect("a model reference")
    }
}

impl endpoint::Endpoint {
    /// What a model request of the session is, by the model it names. The first one on an
    /// offered model makes that model the run's. `Superseded`: the model isn't the run's
    /// any more, the server has the right one again, and the request isn't to be sent.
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
        let Some(directory) = self
            .host
            .attached
            .lock()
            .unwrap()
            .by_reference(reference)
            .map(|attached| attached.directory.clone())
        else {
            return Ok(ModelRequest::Unchanged);
        };
        let mut sent = json!({"providerID": value["provider"], "id": value["model"]});
        if value["variant"].is_string() {
            sent["variant"] = value["variant"].clone();
        }
        let mut named = None;
        for selection in models.candidates() {
            let native = self.host.native_selection(selection, &directory).await;
            if same_model(&sent, &native) {
                named = Some(selection);
                break;
            }
        }
        let step = value["newest"]
            .as_str()
            .filter(|mid| !mid.is_empty())
            .unwrap_or(&models.run_id);
        let request = self
            .runner
            .begin_model_request(
                reference,
                &models.run_id,
                step,
                named,
                crate::runner::model_change::AnswerSign::Messages,
            )
            .await
            .map_err(|_| "shim_unavailable")?;
        if request == ModelRequest::Superseded {
            tracing::info!(target: "opencode2", session = %reference, run = %models.run_id,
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

    /// The first request of a newly picked model failed before any answer, with `error` as
    /// OpenCode names it. Answers whether the turn has its earlier model again, so that
    /// OpenCode is to prepare the request anew.
    pub(super) async fn failed_model_step(
        &self,
        reference: &str,
        error: &Value,
    ) -> Result<Value, &'static str> {
        let refused = self
            .runner
            .model_request_failed(reference, failure(error))
            .await
            .map_err(|_| "shim_unavailable")?;
        Ok(json!({"retry": matches!(refused, Refused::Back(_))}))
    }
}

/// What `error` says of the request. A limit, a sign-in or a request that the provider
/// doesn't take was refused before the model did any work. A failed connection, a timeout, an
/// error inside the provider or an answer that a filter stopped leaves open what happened there.
fn failure(error: &Value) -> RequestFailure {
    let known = || {
        crate::runner::read::host_error(&json!({"name": error["type"],
            "data": {"message": error["message"]}}))
    };
    let kind = error["type"].as_str().unwrap_or_default();
    let refused = matches!(
        kind.strip_prefix("provider."),
        Some(
            "rate-limit"
                | "quota"
                | "auth"
                | "invalid-request"
                | "unsupported-operation"
                | "no-route"
                | "go-access"
                | "go-active"
                | "free-limit"
                | "chatgpt-limit"
                | "chatgpt-workspace-limit"
        )
    );
    // OpenCode has no name of its own for a provider that is too busy.
    let busy = kind == "provider.internal"
        && error["message"]
            .as_str()
            .is_some_and(|message| message.to_ascii_lowercase().contains("overloaded"));
    match (refused, busy) {
        (true, _) => RequestFailure::Refused(known()),
        (_, true) => RequestFailure::Busy(known()),
        _ => RequestFailure::Unknown,
    }
}
