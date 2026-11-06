//! Content-free hints staged with live native entries and queued only after commit.
//! The same publisher carries the runner's turn events (`turn_events`).
//!
//! A step recorded only through resync (for example, while the module was down)
//! gets no hint. Consumers reconcile missed steps from durable reads.
use super::{Runner, SessionRecord};
use crate::session_events::{Notice, Publisher};
use cortexkit_role_llm_runner::{
    step_events::{StepFinished, StepRef},
    SessionIdentity,
};
use serde_json::Value;
use std::sync::Arc;

impl Runner {
    pub(crate) fn set_step_publisher(&self, publisher: Arc<Publisher>) {
        *self
            .store
            .step_publisher
            .write()
            .unwrap_or_else(|p| p.into_inner()) = Some(publisher);
    }
}

pub(super) fn notice(
    session: &SessionRecord,
    value: &Value,
    run_id: &str,
    seq: u64,
    written_at: u64,
    cancelled: bool,
) -> Option<Notice> {
    let info = &value["info"];
    if session.harness != "opencode"
        || session.host.is_none()
        || info["role"] != "assistant"
        || info["summary"] == true
        || crate::compaction::opencode::marker(value)
        || (!info["time"]["completed"].is_number() && !info["error"].is_object())
    {
        return None;
    }
    let mid = info["id"].as_str()?;
    let status = if info["error"]["name"] == "MessageAbortedError" {
        if cancelled {
            "cancelled"
        } else {
            "interrupted"
        }
    } else if info["error"].is_object() {
        "failed"
    } else {
        "completed"
    };
    let runner = crate::runner_module(&session.harness);
    let session_ref = cortexkit_role_llm_runner::session_ref(&SessionIdentity {
        runner,
        harness: &session.harness,
        session: &session.session,
    });
    // This is the committed native entry's position, not a subscription sequence.
    // User and tool entries share this log, so gaps between step hints are normal.
    let position = StepRef::new(runner, session_ref, &session.lineage, seq);
    let mut hint = StepFinished::new(
        position,
        run_id,
        mid,
        std::num::NonZeroU64::MIN,
        status,
        &session.harness,
        &session.session,
        info["providerID"].as_str().unwrap_or_default(),
        info["modelID"].as_str().unwrap_or_default(),
        info["time"]["created"].as_u64().unwrap_or(written_at),
        info["time"]["completed"].as_u64().unwrap_or(written_at),
    )
    .with_harness_step_ref(mid)
    .with_usage(super::usage::step(info));
    if hint.reasoning_tokens.is_some() {
        hint.reasoning_included_in_output = Some(true);
    }
    // Only known provider classifications are copied; arbitrary host strings could
    // contain user content. Unavailable request and cache-TTL facts stay absent.
    if let Some(
        reason @ ("stop" | "length" | "tool-calls" | "content-filter" | "error" | "other"
        | "unknown"),
    ) = info["finish"].as_str()
    {
        hint.finish_reason = Some(reason.into());
    }
    match Notice::step_finished(
        &hint,
        session.launch.agent.clone(),
        session.launch.scope.clone(),
    ) {
        Ok(notice) => Some(notice),
        Err(_) => {
            tracing::warn!(target: "session_events", reason = "step_hint_invalid", "step hint unavailable");
            None
        }
    }
}
