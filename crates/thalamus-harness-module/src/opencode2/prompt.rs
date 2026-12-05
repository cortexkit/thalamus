use super::*;
use crate::runner::held_ends::PromptDisposition;
use thalamus_harness_opencode::http::{ClientError, NotSent};

impl Opencode2Host {
    pub(super) async fn ready_handover(
        &self,
        key: &str,
        request: DeliveryRequest,
    ) -> Result<Receipt, crate::runner::host::HandoverError> {
        use crate::runner::host::{HandoverError, Host};
        self.check_worker_billing(key, &request.session)?;
        if self.config.loader.is_none() {
            return self
                .deliver(key, request)
                .await
                .map_err(HandoverError::Adapter);
        }
        let session = self
            .session(key)
            .filter(|session| *session == request.session)
            .ok_or(HandoverError::Adapter(DeliverError::SessionGone))?;
        let client = self
            .client()
            .await
            .map_err(|_| HandoverError::Adapter(DeliverError::TransportUnavailable))?;
        if let Err(error) = self.loader_ready(&client, &session.0).await {
            tracing::debug!(target: "opencode2", session = %session.0, %error, "the loader is not ready for a hand-over");
            return Err(HandoverError::HostNotReady);
        }
        self.deliver(key, request)
            .await
            .map_err(HandoverError::Adapter)
    }

    pub(super) async fn checked_prompt(
        &self,
        client: &Client,
        session: &str,
        message: &str,
        body: Value,
    ) -> Result<Value, ClientError> {
        let result = client.prompt(session, body).await;
        if let Err(ClientError::PromptAnswered(error)) = &result {
            // Headers settle the POST, but not whether it stored the prompt. Only the
            // shared double-read/withdrawal proof permits retrying without a late run.
            match ended_runs::withdraw_unstored(client, session, message).await {
                Ok(PromptDisposition::Withdrawn) => {
                    return Err(ClientError::NotSent(NotSent {
                        cause: thalamus_harness::ledger::not_forwarded_causes::NOT_FORWARDED,
                        blocking: None,
                        message: Some(error.to_string()),
                    }));
                }
                Ok(PromptDisposition::Stored | PromptDisposition::Unknown) => {}
                Err(proof_error) => {
                    tracing::warn!(target: "opencode2", session, message_id = message, %proof_error,
                        "an answered prompt error could not be proven unforwarded");
                }
            }
        }
        result
    }
}
