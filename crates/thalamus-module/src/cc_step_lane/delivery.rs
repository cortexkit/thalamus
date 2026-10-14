//! Publication write-ahead and Channel-2 delivery for one wire turn.
//!
//! The observer travels with the forward plan. Before dispatch it records the exact
//! final byte digest and reconstruction recipe as the lineage's intent; after headers it
//! records the dispatch, and only a 2xx status turns a served notice into a receipt
//! that the next status reports to Magic Context. It owns the lineage actor, so
//! dropping it after headers is what lets the next turn or the compaction hook proceed.

use cortexkit_role_compaction_provider::notice::PublishedView;
use thalamus_core::{
    mid::cc_step_state::{HeldActor, NoticeAck, PublicationIntent, ViewGeneration},
    transform::DispatchObserver,
};

use crate::step_contract::adapters::Channel2Ack;

pub(super) struct TurnPublication {
    pub held: HeldActor,
    pub request_id: String,
    pub input_digest: String,
    pub view: ViewGeneration,
    pub published_view: PublishedView,
    pub source_mids: Vec<String>,
    pub provider_generation: String,
    /// The notice written into this request, if any.
    pub notice: Option<String>,
}

fn sha256(bytes: &[u8]) -> String {
    cortexkit_role_compaction_provider::view::sha256(bytes)
}

impl DispatchObserver for TurnPublication {
    fn before_dispatch(&self, final_body: &[u8]) -> Result<(), String> {
        let _profile = super::profile::publication(final_body.len());
        #[cfg(test)]
        super::benchmark::sample_wal();
        let actor = self.held.actor();
        let result = actor
            .prepare_publication(PublicationIntent {
                request_id: self.request_id.clone(),
                input_digest: self.input_digest.clone(),
                view: self.view.clone(),
                source_mids: self.source_mids.clone(),
                final_messages_digest: sha256(final_body),
                envelope: final_body.to_vec(),
            })
            .map(|_| ())
            .map_err(|error| error.to_string());
        #[cfg(test)]
        super::benchmark::sample_wal();
        result
    }

    fn after_headers(&self, status: u16) {
        let actor = self.held.actor();
        let Ok(Some(publication)) = actor.publication(&self.request_id) else {
            tracing::warn!(target: "transform", "step publication missing after dispatch");
            return;
        };
        // Any response header means the bytes reached the provider, whatever it said.
        if let Err(error) = actor.record_dispatched(&self.request_id, &publication.envelope_digest)
        {
            tracing::warn!(target: "transform", "recording step dispatch failed: {error}");
            return;
        }
        #[cfg(test)]
        super::benchmark::sample_wal();
        if let Some(directive_id) = self.notice.as_deref() {
            let dispatched = match actor.publication(&self.request_id) {
                Ok(Some(publication)) => publication,
                _ => return,
            };
            // `after_headers` returns nothing for a non-2xx status, so a 529 or any
            // other refusal leaves the notice pending and it is served again.
            if let Some(ack) = Channel2Ack::after_headers(
                directive_id,
                &self.provider_generation,
                &actor.lineage_id(),
                &format!("{}-dispatch", self.request_id),
                self.published_view.clone(),
                &dispatched,
                status,
            ) {
                let recorded = serde_json::to_string(&ack.receipt)
                    .map_err(|error| error.to_string())
                    .and_then(|receipt_json| {
                        actor
                            .update_lane(|lane| {
                                lane.notice_ack = Some(NoticeAck {
                                    delivered_id: ack.delivered_id.clone(),
                                    receipt_json,
                                });
                                Ok(())
                            })
                            .map_err(|error| error.to_string())
                    });
                if let Err(error) = recorded {
                    tracing::warn!(target: "transform", "recording notice delivery failed: {error}");
                }
            }
        }
        // Retain this request's recovery recipe and collect byte chunks no saved
        // request needs, so completed requests do not accumulate their own copies.
        if let Err(error) = actor.retire_publications_except(&self.request_id) {
            tracing::warn!(target: "transform", "retiring step publications failed: {error}");
        }
        #[cfg(test)]
        super::benchmark::sample_wal();
    }
}
