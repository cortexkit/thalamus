//! Check each replacement page's request ID, cursor and full view metadata
//! (ID, version, length, digest), so a page from another view cannot be joined
//! merely because its bytes happen to produce the expected final digest.

use super::{identity_view_id, Failure, StepClient, VerifiedView};
use cortexkit_role_compaction_provider as compaction;
use cortexkit_role_compaction_provider::{
    answer::{CompactionMessage, Coverage},
    view::{RawPayload, ViewReadAnswer, ViewReadRequest, ViewRef},
};
use std::time::Instant;
use thalamus_core::mid::cc_step_state::SourceMessage;

pub(super) enum ViewFailure {
    // The replacement was decoded but contradicts the bundle or admitted sources.
    Structural(Failure),
    // No trustworthy replacement was obtained; the step must retain its refusal.
    Refused(Failure),
}

impl ViewFailure {
    pub(super) fn into_failure(self) -> Failure {
        match self {
            Self::Structural(failure) | Self::Refused(failure) => failure,
        }
    }
}

impl From<Failure> for ViewFailure {
    fn from(failure: Failure) -> Self {
        // Setup and failed retrieval do not provide a verified replacement. Keep
        // those refusals even if a read error shares a code such as digest_mismatch.
        Self::Refused(failure)
    }
}

impl StepClient {
    pub(super) async fn verify_view(
        &self,
        compaction: &CompactionMessage,
        coverage: Option<&Coverage>,
        request_id: &str,
        lineage: &str,
        sources: &[SourceMessage],
        deadline: Instant,
    ) -> Result<VerifiedView, ViewFailure> {
        let bundle = &self.plan()?.bundle;
        let Some(frozen) = compaction.raw_view.as_ref() else {
            if !compaction.range.is_empty() || coverage.is_some() {
                return Err(ViewFailure::Structural(Failure::local("raw_view")));
            }
            if !compaction.replacement.is_empty() {
                tracing::warn!(
                    target: "transform",
                    request_id,
                    "refused unfrozen_insertion: non-empty replacement without raw_view"
                );
                return Err(ViewFailure::Structural(Failure::local(
                    "unfrozen_insertion",
                )));
            }
            // An empty insertion changes no source bytes. Freeze only local head
            // metadata, not a role FrozenView: an identity has no native endpoint.
            // Normalize its served range to zero so all source messages remain tail.
            let bytes = "[]".to_string();
            return Ok(VerifiedView {
                view: ViewRef {
                    view_id: identity_view_id(&compaction.compaction_id, compaction.version),
                    version: compaction.version,
                    byte_length: bytes.len() as u64,
                    sha256: compaction::view::sha256(bytes.as_bytes()),
                },
                range: compaction::answer::Range::new(0, 0),
                bytes,
            });
        };
        if compaction.range.is_empty() {
            return Err(ViewFailure::Structural(Failure::local("raw_view")));
        }
        frozen
            .validate()
            .map_err(|_| ViewFailure::Structural(Failure::local("invalid_view")))?;
        if frozen.view.version != compaction.version
            || frozen.profile != bundle.profile
            || frozen.profile_generation != bundle.profile_generation
            || frozen.provider_generation != bundle.provider_generation
            || frozen.lineage_id != lineage
        {
            return Err(ViewFailure::Structural(Failure::local("view_fence")));
        }
        if !compaction.range.is_empty() {
            // Record only part counts, ordinals, range bounds and the message role,
            // never source contents or IDs. Distinct codes identify the endpoint
            // consistency condition that prevented the rebuilt view from being used.
            let endpoint_failure = |code: &str| {
                let source = sources.iter().find(|s| s.mid == frozen.endpoint.message_id);
                let native: Option<serde_json::Value> =
                    source.and_then(|s| serde_json::from_slice(&s.ingest).ok());
                let count = native.as_ref().map(|message| {
                    if message["content"].is_string() {
                        1
                    } else {
                        message["content"].as_array().map_or(0, |parts| parts.len())
                    }
                });
                let role = native
                    .as_ref()
                    .and_then(|message| message["role"].as_str())
                    .filter(|role| matches!(*role, "user" | "assistant" | "system"));
                let details = serde_json::json!({
                    "part_index": frozen.endpoint.part_index,
                    "part_count": count,
                    "role": role,
                    "coverage_ordinal": coverage.map(|c| c.ordinal),
                    "source_ordinal": source.map(|s| s.ordinal),
                    "range_from": compaction.range.from,
                    "range_to": compaction.range.to,
                    "partial_message_cut": bundle.partial_message_cut,
                });
                let mut failure = Failure::local(code);
                if let Failure::Refused { message, .. } = &mut failure {
                    *message = details.to_string();
                }
                ViewFailure::Structural(failure)
            };
            let coverage = coverage.ok_or_else(|| endpoint_failure("endpoint_no_coverage"))?;
            let source = sources
                .iter()
                .find(|s| s.mid == frozen.endpoint.message_id)
                .ok_or_else(|| endpoint_failure("endpoint_unknown_mid"))?;
            let native: serde_json::Value = serde_json::from_slice(&source.ingest)
                .map_err(|_| endpoint_failure("endpoint_unreadable_source"))?;
            let count = if native["content"].is_string() {
                1
            } else {
                native["content"].as_array().map_or(0, |a| a.len())
            };
            if coverage.endpoint.as_ref() != Some(&frozen.endpoint) {
                return Err(endpoint_failure("endpoint_mismatch"));
            }
            if coverage.end_mid != frozen.endpoint.message_id {
                return Err(endpoint_failure("endpoint_end_mid"));
            }
            if coverage.ordinal != source.ordinal {
                return Err(endpoint_failure("endpoint_ordinal"));
            }
            if source.ordinal.checked_add(1) != Some(compaction.range.to) {
                return Err(endpoint_failure("endpoint_range_to"));
            }
            if frozen.endpoint.part_index >= count as u64 {
                return Err(endpoint_failure("endpoint_part_out_of_range"));
            }
            if !bundle.partial_message_cut && frozen.endpoint.part_index + 1 != count as u64 {
                return Err(endpoint_failure("endpoint_not_last_part"));
            }
        }
        let bytes = match &frozen.payload {
            RawPayload::Inline { bytes } => bytes.clone(),
            RawPayload::Reference { view } if bundle.raw_view_read => {
                self.read_view(view, deadline).await?
            }
            RawPayload::Reference { .. } => {
                return Err(ViewFailure::Refused(Failure::local("raw_view_read")))
            }
        };
        frozen
            .view
            .check_bytes(bytes.as_bytes())
            .map_err(|_| ViewFailure::Structural(Failure::local("digest_mismatch")))?;
        let messages: Vec<Box<serde_json::value::RawValue>> = serde_json::from_str(&bytes)
            .map_err(|_| ViewFailure::Structural(Failure::local("invalid_view")))?;
        let decoded: Vec<serde_json::Value> = messages
            .iter()
            .map(|raw| serde_json::from_str(raw.get()))
            .collect::<Result<_, _>>()
            .map_err(|_| ViewFailure::Structural(Failure::local("invalid_view")))?;
        if decoded != compaction.replacement {
            return Err(ViewFailure::Structural(Failure::local(
                "replacement_mismatch",
            )));
        }
        for raw in messages {
            let message = crate::cc_step_codec::IngestMessage::from_raw(&raw)
                .map_err(|_| ViewFailure::Structural(Failure::local("invalid_view")))?;
            if message.raw().get() != raw.get() {
                return Err(ViewFailure::Structural(Failure::local("invalid_view")));
            }
        }
        Ok(VerifiedView {
            view: frozen.view.clone(),
            range: compaction.range,
            bytes,
        })
    }

    pub async fn read_view(&self, view: &ViewRef, deadline: Instant) -> Result<String, Failure> {
        let bundle = &self.plan()?.bundle;
        if !bundle.raw_view_read {
            return Err(Failure::local("raw_view_read"));
        }
        let mut bytes = String::new();
        loop {
            let cursor = bytes.len() as u64;
            let sequence = {
                let mut next = self
                    .request_sequence
                    .lock()
                    .map_err(|_| Failure::local("request_sequence"))?;
                let sequence = *next;
                *next = sequence
                    .checked_add(1)
                    .ok_or_else(|| Failure::local("request_sequence"))?;
                sequence
            };
            let request = ViewReadRequest {
                request_id: format!("view-{}-{}-{}", sequence, view.version, cursor),
                view_id: view.view_id.clone(),
                version: view.version,
                sha256: view.sha256.clone(),
                byte_cursor: cursor,
            };
            let (answer, _): (ViewReadAnswer, _) = self
                .rpc(
                    "compaction.view.read",
                    &request,
                    cortexkit_role_step_transform_provider::claude_code::MAX_ENVELOPE_BYTES,
                    deadline,
                )
                .await?;
            match answer {
                ViewReadAnswer::Refuse { request_id, code } => {
                    if request_id != request.request_id {
                        return Err(Failure::local("superseded_request"));
                    }
                    return Err(Failure::local(match code {
                        compaction::view::ViewReadRefusal::UnknownVersion => "unknown_version",
                        compaction::view::ViewReadRefusal::DigestMismatch => "digest_mismatch",
                        compaction::view::ViewReadRefusal::InvalidCursor => "invalid_cursor",
                        compaction::view::ViewReadRefusal::InvalidView => "invalid_view",
                        compaction::view::ViewReadRefusal::UnavailableLane => "unavailable_lane",
                        compaction::view::ViewReadRefusal::EnvelopeTooLarge => "envelope_too_large",
                    }));
                }
                ViewReadAnswer::Page {
                    request_id,
                    view: echoed,
                    byte_cursor,
                    bytes: page,
                    next_byte_cursor,
                } => {
                    if request_id != request.request_id || byte_cursor != cursor {
                        return Err(Failure::local("page_fence"));
                    }
                    if echoed != *view {
                        return Err(Failure::local("digest_mismatch"));
                    }
                    if page.len() > bundle.caps.view_page_bytes {
                        return Err(Failure::local("envelope_too_large"));
                    }
                    let end = cursor
                        .checked_add(page.len() as u64)
                        .ok_or_else(|| Failure::local("invalid_cursor"))?;
                    if end > view.byte_length
                        || next_byte_cursor.is_some_and(|next| {
                            next != end || next <= cursor || next >= view.byte_length
                        })
                    {
                        return Err(Failure::local("invalid_cursor"));
                    }
                    bytes.push_str(&page);
                    if next_byte_cursor.is_none() {
                        view.check_bytes(bytes.as_bytes())
                            .map_err(|_| Failure::local("digest_mismatch"))?;
                        return Ok(bytes);
                    }
                }
            }
        }
    }
}
