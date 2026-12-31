//! Another model in the middle of a turn. Pi reads the model and the thinking level of its
//! session before each model request, its own retries included, so setting them offers them
//! for the next request and touches none that is under way.
use super::*;
use cortexkit_role_llm_runner::head_selection::PlanModel;

impl PiHeadHost {
    pub(super) fn rpc_for(&self, reference: &str) -> Option<Arc<PiRpc>> {
        self.attached
            .lock()
            .unwrap()
            .values()
            .find(|attached| attached.reference == reference)
            .and_then(Attached::rpc)
    }

    /// Make `selection` the model of every later request of the session. Unlike a run's
    /// start ([`Self::run_model`]) this doesn't wait for a quiet Pi.
    pub(super) async fn switch_model(
        &self,
        reference: &str,
        selection: &PlanModel,
    ) -> Result<(), crate::runner::Refusal> {
        let away = |error: String| crate::runner::Refusal::new("host_unavailable", &error, None);
        let refused = |error: String| {
            crate::runner::Refusal::new(
                "unsupported_model",
                &error,
                Some(json!({"field": "model"})),
            )
        };
        let failed = |error: RpcError| match error {
            RpcError::Refused { message, .. } => {
                refused(message.unwrap_or_else(|| "Pi refused the model".into()))
            }
            error => away(format!("Pi can't be asked for the model: {error}")),
        };
        let rpc = self
            .rpc_for(reference)
            .ok_or_else(|| away("the chat isn't open in Pi".into()))?;
        let provider = rpc
            .native_provider(&selection.provider, &selection.model)
            .await;
        let Some(variant) = selection.variant.as_deref() else {
            return rpc
                .reset_level(provider, &selection.model, true)
                .await
                .map_err(failed);
        };
        let Some(level) = thinking_level(variant) else {
            return Err(refused(format!(
                "{variant} isn't one of Pi's thinking levels"
            )));
        };
        rpc.set_model(provider, &selection.model)
            .await
            .map_err(failed)?;
        match rpc.set_thinking_level(level).await.map_err(failed)? {
            Some(running) if running != level => Err(refused(format!(
                "Pi runs {}/{} at thinking level {running}, not {level}",
                selection.provider, selection.model
            ))),
            _ => Ok(()),
        }
    }
}
