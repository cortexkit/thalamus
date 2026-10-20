//! The runner's only path to the shared receipt ledger. Receipts, the delivery's Codex
//! client message id and the adapter checkpoint all live in that one ledger; the runner
//! keeps no second delivery store. A test scans the runner sources to keep ledger calls here.
use super::*;

const CHECKPOINT_KEY: &str = "codex-v1";
/// Host metadata encoding: `message_id` is the `clientUserMessageId` written to Codex and
/// reported back as the user item's `clientId`. Codex has no separate part id.
pub(super) const CLIENT_ID_ENCODING: &str = "codex-client-user-message-id-v1";

impl Runner {
    pub(super) fn sequence_floor(&self, session: &SessionHandle) -> Result<u64, RunnerError> {
        self.ledger()
            .prepare_adapter_session(session, &HarnessIdentity::Codex, None)?;
        Ok(self.ledger().adapter_sequence_floor_for(&session.id)?)
    }
    fn ledger(&self) -> MutexGuard<'_, Ledger> {
        lock(&self.inner.ledger)
    }

    pub(super) fn save(&self, state: &Session) -> Result<(), RunnerError> {
        self.ledger().save_adapter_checkpoint(
            CHECKPOINT_KEY,
            &state.checkpoint.handle.id,
            &state.checkpoint,
        )?;
        Ok(())
    }

    pub(super) fn load_checkpoint(
        &self,
        session: &SessionId,
    ) -> Result<Option<Checkpoint>, RunnerError> {
        Ok(self.ledger().adapter_checkpoint(CHECKPOINT_KEY, session)?)
    }

    pub(super) fn admit(&self, request: DeliveryRequest) -> Result<Receipt, RunnerError> {
        Ok(self
            .ledger()
            .accept(request, self.inner.clock.now())?
            .receipt)
    }

    pub(super) fn transition(
        &self,
        id: &DeliveryId,
        to: ReceiptState,
    ) -> Result<Receipt, RunnerError> {
        Ok(self.ledger().transition(id, to, self.inner.clock.now())?)
    }

    pub(super) fn record(&self, id: &DeliveryId) -> Result<Receipt, RunnerError> {
        self.ledger()
            .record(id)?
            .ok_or(RunnerError::InvalidResponse)
    }

    pub(super) fn receipts(&self, session: &SessionId) -> Result<Vec<Receipt>, RunnerError> {
        Ok(self.ledger().session_receipts(session)?)
    }

    /// The delivery's Codex client message id: the one already saved in the ledger, or a
    /// new random UUID saved there now, before anything is written to Codex. Stability
    /// comes from that saved copy, so every retry and restart writes the same id.
    pub(super) fn client_id(&self, receipt: &Receipt) -> Result<String, RunnerError> {
        if let Some(saved) = &receipt.host_metadata {
            return if saved.encoding == CLIENT_ID_ENCODING {
                Ok(saved.message_id.0.clone())
            } else {
                Err(RunnerError::InvalidResponse)
            };
        }
        let bits = rand::random::<u128>();
        // RFC 4122 version 4 (random) with the RFC variant bits.
        let bits = (bits & !(0xf << 76) | (0x4 << 76)) & !(0x3 << 62) | (0x2 << 62);
        let hex = format!("{bits:032x}");
        let uuid = format!(
            "{}-{}-{}-{}-{}",
            &hex[0..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..32]
        );
        let bound = self.ledger().bind_host_metadata(
            &receipt.request.delivery_id,
            HostDeliveryMetadata {
                encoding: CLIENT_ID_ENCODING.into(),
                message_id: MessageId(uuid),
                part_id: String::new(),
            },
        )?;
        bound
            .host_metadata
            .map(|saved| saved.message_id.0)
            .ok_or(RunnerError::InvalidResponse)
    }
}
