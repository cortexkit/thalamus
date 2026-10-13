//! Convert immutable ledger sources and provider response records to role types.
//! These helpers do not persist anything; cc_step_state::LineageActor owns that.

use cortexkit_role_compaction_provider::{
    notice::{DispatchReceipt, PublishedView},
    status::{Estimate, MessageRef, StatusMessage, StepStatus},
    view::sha256,
};
use serde_json::Value;
use thalamus_core::{
    mid::cc_step_state::{Publication, SourceMessage},
    transform::TransformGeometry,
    turn_phase::is_tool_continuation,
};

use super::{Failure, FrozenPlan};
use crate::cc_step_codec::{IngestMessage, StepMessage};

pub fn source_message(source: &SourceMessage) -> Result<StepMessage, Failure> {
    let raw = serde_json::value::RawValue::from_string(
        String::from_utf8(source.ingest.clone()).map_err(|_| Failure::local("raw_message"))?,
    )
    .map_err(|_| Failure::local("raw_message"))?;
    let ingest = IngestMessage::from_raw(&raw).map_err(|_| Failure::local("raw_message"))?;
    // A ledger entry must already contain the codec's immutable transport-free bytes.
    if ingest.raw().get().as_bytes() != source.ingest {
        return Err(Failure::local("raw_message"));
    }
    Ok(ingest.step_message(source.mid.clone(), source.ordinal))
}

pub fn status_message(source: &SourceMessage) -> Result<StatusMessage, Failure> {
    let step = source_message(source)?;
    Ok(StatusMessage {
        ordinal: step.ordinal,
        mid: step.mid,
        message: serde_json::from_str(step.message.get())
            .map_err(|_| Failure::local("raw_message"))?,
        raw_message: Some(step.message.get().into()),
    })
}

pub struct StatusInput<'a> {
    pub request_id: &'a str,
    pub step_id: &'a str,
    pub request_body: &'a [u8],
    pub geometry: &'a TransformGeometry,
    pub context_window: Option<u64>,
    pub estimate: Estimate,
    pub after_ordinal: Option<u64>,
    pub now: u64,
}

/// Reuse the turn's admitted snapshot: paging must not re-read the whole source ledger.
pub(crate) fn status_from_sources(
    sources: &[SourceMessage],
    lineage: &str,
    plan: &FrozenPlan,
    input: StatusInput<'_>,
) -> Result<StepStatus, Failure> {
    #[derive(serde::Deserialize)]
    struct Body<'a> {
        model: &'a str,
        max_tokens: u64,
        #[serde(borrow)]
        messages: Vec<&'a serde_json::value::RawValue>,
    }
    let body: Body<'_> =
        serde_json::from_slice(input.request_body).map_err(|_| Failure::local("request_body"))?;
    let reserve = body.max_tokens;
    let wall = input.geometry.usable_hard;
    let hard = wall
        .checked_sub(reserve)
        .filter(|hard| *hard > 0)
        .ok_or_else(|| Failure::local("geometry"))?;
    let geometry = cortexkit_role_compaction_provider::geometry::Geometry {
        usable_soft: input.geometry.usable_soft.min(hard),
        usable_hard: hard,
        absolute_wall: wall,
        derivation: input.geometry.derivation.clone(),
    };
    if !geometry.is_valid(input.context_window) {
        return Err(Failure::local("geometry"));
    }
    // Tool continuation depends on the latest assistant and the messages after it,
    // not on text/media in the older history.
    let mut recent: Vec<Value> = Vec::new();
    for raw in body.messages.iter().rev() {
        let message: Value =
            serde_json::from_str(raw.get()).map_err(|_| Failure::local("messages"))?;
        let assistant = message["role"] == "assistant";
        recent.push(message);
        if assistant {
            break;
        }
    }
    recent.reverse();
    let mid_turn = is_tool_continuation(&recent);
    let model = body.model;
    let mut status = StepStatus::new(
        &plan.session,
        "claude-code",
        input.request_id,
        lineage,
        input.step_id,
        if mid_turn { "tool_step" } else { "user_turn" },
        model,
        input.estimate,
        input.now,
    )
    .with_geometry(geometry)
    .with_output_reserve(reserve)
    .with_mid_turn(mid_turn);
    status.context_window = input.context_window;
    status.after_ordinal = input.after_ordinal;
    status.newest = sources.last().map(|source| MessageRef {
        ordinal: source.ordinal,
        mid: source.mid.clone(),
    });
    for source in sources
        .iter()
        .filter(|s| input.after_ordinal.is_none_or(|cursor| s.ordinal > cursor))
    {
        status.messages.push(status_message(source)?);
    }
    Ok(status)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Channel2Ack {
    pub delivered_id: String,
    pub receipt: DispatchReceipt,
}

impl Channel2Ack {
    /// Pass the exact WAL publication only after its provider response headers
    /// arrive. Only 2xx acknowledges the notice; sending bytes, hook completion,
    /// transport errors, and 4xx/5xx responses must leave it pending.
    pub fn after_headers(
        directive_id: &str,
        provider_generation: &str,
        lineage_id: &str,
        dispatch_id: &str,
        applied_view: PublishedView,
        publication: &Publication,
        status: u16,
    ) -> Option<Self> {
        if !(200..300).contains(&status) {
            return None;
        }
        if matches!(
            publication.dispatch,
            thalamus_core::mid::cc_step_state::DispatchState::Prepared
        ) || directive_id.is_empty()
            || dispatch_id.is_empty()
            || applied_view.view_id.is_empty()
            || lineage_id.is_empty()
            || provider_generation.is_empty()
        {
            return None;
        }
        Some(Self {
            delivered_id: directive_id.into(),
            receipt: DispatchReceipt {
                provider_generation: provider_generation.into(),
                lineage_id: lineage_id.into(),
                request_id: publication.intent.request_id.clone(),
                dispatch_id: dispatch_id.into(),
                applied_view,
                final_wire_sha256: sha256(&publication.intent.envelope),
            },
        })
    }

    pub fn apply(&self, status: &mut StepStatus) {
        status.channel2_delivered_id = Some(self.delivered_id.clone());
        status.channel2_receipt = Some(self.receipt.clone());
    }
}
