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

impl StepClient {
    pub(super) async fn verify_view(
        &self,
        compaction: &CompactionMessage,
        coverage: Option<&Coverage>,
        request_id: &str,
        lineage: &str,
        sources: &[SourceMessage],
        deadline: Instant,
    ) -> Result<VerifiedView, Failure> {
        let bundle = &self.plan()?.bundle;
        let Some(frozen) = compaction.raw_view.as_ref() else {
            if !compaction.range.is_empty() || coverage.is_some() {
                return Err(Failure::local("raw_view"));
            }
            if !compaction.replacement.is_empty() {
                tracing::warn!(
                    target: "transform",
                    request_id,
                    "refused unfrozen_insertion: non-empty replacement without raw_view"
                );
                return Err(Failure::local("unfrozen_insertion"));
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
            return Err(Failure::local("raw_view"));
        }
        frozen
            .validate()
            .map_err(|_| Failure::local("invalid_view"))?;
        if frozen.view.version != compaction.version
            || frozen.profile != bundle.profile
            || frozen.profile_generation != bundle.profile_generation
            || frozen.provider_generation != bundle.provider_generation
            || frozen.lineage_id != lineage
        {
            return Err(Failure::local("view_fence"));
        }
        if !compaction.range.is_empty() {
            let coverage = coverage.ok_or_else(|| Failure::local("endpoint"))?;
            let source = sources
                .iter()
                .find(|s| s.mid == frozen.endpoint.message_id)
                .ok_or_else(|| Failure::local("endpoint"))?;
            let native: serde_json::Value =
                serde_json::from_slice(&source.ingest).map_err(|_| Failure::local("endpoint"))?;
            let count = if native["content"].is_string() {
                1
            } else {
                native["content"].as_array().map_or(0, |a| a.len())
            };
            if coverage.endpoint.as_ref() != Some(&frozen.endpoint)
                || coverage.end_mid != frozen.endpoint.message_id
                || coverage.ordinal != source.ordinal
                || source.ordinal.checked_add(1) != Some(compaction.range.to)
                || frozen.endpoint.part_index >= count as u64
                || (!bundle.partial_message_cut && frozen.endpoint.part_index + 1 != count as u64)
            {
                return Err(Failure::local("endpoint"));
            }
        }
        let bytes = match &frozen.payload {
            RawPayload::Inline { bytes } => bytes.clone(),
            RawPayload::Reference { view } if bundle.raw_view_read => {
                self.read_view(view, deadline).await?
            }
            RawPayload::Reference { .. } => return Err(Failure::local("raw_view_read")),
        };
        frozen
            .view
            .check_bytes(bytes.as_bytes())
            .map_err(|_| Failure::local("digest_mismatch"))?;
        let messages: Vec<Box<serde_json::value::RawValue>> =
            serde_json::from_str(&bytes).map_err(|_| Failure::local("invalid_view"))?;
        let decoded: Vec<serde_json::Value> = messages
            .iter()
            .map(|raw| serde_json::from_str(raw.get()))
            .collect::<Result<_, _>>()
            .map_err(|_| Failure::local("invalid_view"))?;
        if decoded != compaction.replacement {
            return Err(Failure::local("replacement_mismatch"));
        }
        for raw in messages {
            let message = crate::cc_step_codec::IngestMessage::from_raw(&raw)
                .map_err(|_| Failure::local("invalid_view"))?;
            if message.raw().get() != raw.get() {
                return Err(Failure::local("invalid_view"));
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
