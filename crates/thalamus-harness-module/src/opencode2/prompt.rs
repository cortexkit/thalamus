use super::*;
use crate::runner::held_ends::PromptDisposition;
use thalamus_harness_opencode::http::{ClientError, NotSent, Place};

/// How long a hand-over the holder had no room for waits before it reports so. The runner
/// offers the prompt again at once, and each offer leaves a receipt.
const HOLDER_FULL_PAUSE: std::time::Duration = std::time::Duration::from_secs(1);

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

    /// The server's client with a place among the changes under way, for one hand-over.
    /// Many sessions can hand over at the same moment, after a restart for example, and
    /// the holder refuses more than it has room for.
    pub(super) async fn client_for_handover(
        &self,
    ) -> Result<(idle::CallClient, Place), DeliverError> {
        loop {
            let client = self
                .client()
                .await
                .map_err(|_| DeliverError::TransportUnavailable)?;
            let place = client.place().await;
            if !place.waited {
                return Ok((client, place));
            }
            // The server may have been replaced during the wait, and its place with it.
            let now = self
                .client()
                .await
                .map_err(|_| DeliverError::TransportUnavailable)?;
            if Arc::ptr_eq(&client, &now) {
                return Ok((client, place));
            }
        }
    }

    pub(super) async fn holder_full_pause(&self, not_sent: &NotSent) {
        if not_sent.cause == thalamus_harness::ledger::not_forwarded_causes::HOLDER_FULL {
            tokio::time::sleep(HOLDER_FULL_PAUSE).await;
        }
    }

    /// Post a prompt and say how it ended. `place` is given up before the server is read
    /// for proof, which can send a change of its own.
    pub(super) async fn checked_prompt(
        &self,
        client: &Client,
        place: Place,
        session: &str,
        message: &str,
        body: Value,
    ) -> Result<Value, ClientError> {
        let result = client.prompt_in(&place, session, body).await;
        drop(place);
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
