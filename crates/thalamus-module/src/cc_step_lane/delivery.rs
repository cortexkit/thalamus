//! Records the exact final request body durably before it is sent upstream. When the
//! provider rejects a request, the observer that reads its error body keeps only the
//! session and the view version the request was built from, so an overflow is recorded
//! against that version. It holds neither the session's turn lock nor its ledger hold,
//! so a slow error body never blocks the session's next request.
use super::RuntimeSession;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use thalamus_core::{
    mid::cc_step_state::{HeldActor, PublicationIntent, ViewGeneration},
    transform::{DispatchObserver, ErrorBodyObserver},
};

pub(super) struct TurnPublication {
    held: HeldActor,
    _gate: tokio::sync::OwnedMutexGuard<()>,
    runtime: Arc<RuntimeSession>,
    version: Option<u64>,
    request_id: String,
    input_digest: String,
    source_mids: Vec<String>,
    generation: ViewGeneration,
    main: bool,
}
pub(super) struct SendMetadata {
    pub version: Option<u64>,
    pub request_id: String,
    pub source_mids: Vec<String>,
    pub main: bool,
}
impl TurnPublication {
    pub fn new(
        held: HeldActor,
        gate: tokio::sync::OwnedMutexGuard<()>,
        runtime: Arc<RuntimeSession>,
        input: &[u8],
        send: SendMetadata,
    ) -> Result<Self, String> {
        let SendMetadata {
            version,
            request_id,
            source_mids,
            main,
        } = send;
        let generation = if let Some(version) = version {
            ViewGeneration {
                compaction_id: format!("async:{}", runtime.reference),
                version,
            }
        } else {
            let Some(crate::async_compaction::contract::setup::SetupAnswer::Ready {
                initial, ..
            }) = runtime
                .session
                .recorded_setup()
                .map_err(|e| e.to_string())?
            else {
                return Err("compaction_unavailable: no recorded Setup".into());
            };
            ViewGeneration {
                compaction_id: initial.compaction_id,
                version: initial.version,
            }
        };
        Ok(Self {
            held,
            _gate: gate,
            runtime,
            version,
            request_id,
            input_digest: format!("{:x}", Sha256::digest(input)),
            source_mids,
            generation,
            main,
        })
    }
}
impl DispatchObserver for TurnPublication {
    fn before_dispatch(&self, final_body: &[u8]) -> Result<(), String> {
        let _profile = super::profile::publication(final_body.len());
        self.held
            .actor()
            .prepare_publication(PublicationIntent {
                request_id: self.request_id.clone(),
                input_digest: self.input_digest.clone(),
                view: self.generation.clone(),
                source_mids: self.source_mids.clone(),
                final_messages_digest: format!("{:x}", Sha256::digest(final_body)),
                envelope: final_body.to_vec(),
            })
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
    fn after_headers(&self, status: u16) {
        let actor = self.held.actor();
        let Ok(Some(publication)) = actor.publication(&self.request_id) else {
            tracing::warn!("publication missing after provider headers");
            return;
        };
        if let Err(error) = actor.record_dispatched(&self.request_id, &publication.envelope_digest)
        {
            tracing::warn!(%error,"recording provider dispatch failed");
            return;
        }
        if self.main && (200..300).contains(&status) {
            if let Err(error) = actor.update_lane(|state| {
                state.last_rendered_view = Some(self.generation.clone());
                Ok(())
            }) {
                tracing::warn!(%error,"recording rendered view failed");
            }
        }
        if let Err(error) = actor.retire_publications_except(&self.request_id) {
            tracing::warn!(%error,"retiring provider publications failed");
        }
    }
    fn error_body_observer(&self) -> Option<Arc<dyn ErrorBodyObserver>> {
        self.main.then(|| {
            Arc::new(OverflowObserver {
                runtime: self.runtime.clone(),
                version: self.version,
            }) as Arc<dyn ErrorBodyObserver>
        })
    }
    fn records_usage(&self) -> bool {
        self.main
    }
}
struct OverflowObserver {
    runtime: Arc<RuntimeSession>,
    version: Option<u64>,
}
impl ErrorBodyObserver for OverflowObserver {
    fn observe(&self, status: u16, _headers: &[(String, String)], body: &[u8]) {
        if let Err(error) = self
            .runtime
            .session
            .record_overflow(status, body, self.version)
        {
            tracing::warn!(reason=%error,"recording context overflow failed");
        }
    }
}
