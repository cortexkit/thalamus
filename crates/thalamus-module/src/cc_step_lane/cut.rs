//! The loopback compaction-hook endpoint for the step lane.
//!
//! The hook's request is bound to the recorded conversation (session and agent resolve
//! to the conversation key; the key resolves to its current lineage), and the cut runs
//! under that lineage's actor, the same one wire turns hold through dispatch. The
//! snapshot is the last admitted wire layout from the ledger, not the hook's text, and
//! the status is the last wire turn's status with a fresh request id, so the hook
//! never reports scheduling inputs a wire turn would not.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use cortexkit_role_compaction_provider as compaction;
use thalamus_core::{
    hook_cut::{
        CompactionCall, CompactionCutService, CompactionSource, CutJournal, CutRequest,
        CutResponse, Snapshot, ViewRef,
    },
    mid::cc_step_state::Scope,
};

use super::{now_ms, turn::request_id, LaneInner};
use crate::step_contract::StepClient;

pub(super) async fn cut(lane: &LaneInner, request: CutRequest) -> CutResponse {
    match try_cut(lane, &request).await {
        Ok(answer) => answer,
        Err(reason) => CutResponse::decline(reason),
    }
}

async fn try_cut(lane: &LaneInner, request: &CutRequest) -> Result<CutResponse, String> {
    let key = lane
        .mids
        .current_conversation_key(&request.session_id, request.agent_id.as_deref())
        .map_err(|error| format!("conversation lookup: {error:?}"))?;
    let head = lane
        .ledger
        .head(&key)
        .map_err(|error| error.to_string())?
        .ok_or("this conversation is not managed by the step lane")?;
    let scope = Scope {
        project: head.project,
        conversation_key: key,
        epoch: head.fork,
    };
    let actor = lane
        .ledger
        .actor(&scope)
        .await
        .map_err(|error| error.to_string())?;
    super::turn::completion::reconcile_before_admission(&actor)
        .map_err(|error| error.to_string())?;
    let lineage = actor.lineage_id();
    let client = lane
        .clients
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&lineage)
        .cloned()
        .ok_or("no wire turn has attached this conversation since the gateway started")?;
    let plan = client
        .lock()
        .await
        .plan()
        .map_err(|failure| format!("{failure:?}"))?
        .clone();
    let state = actor.lane().map_err(|error| error.to_string())?;
    let layout = state
        .snapshot
        .clone()
        .ok_or("no admitted request to align with")?;
    let sources = actor.sources().map_err(|error| error.to_string())?;
    let frontier = sources
        .last()
        .map(|source| source.ordinal)
        .ok_or("no admitted source history")?;
    // A status that carries no messages is only accurate if Magic Context has already
    // received every admitted message (the cursor is at the frontier). Wire turns always
    // page the status up to the frontier, so any other cursor declines.
    if state.cursor != Some(frontier) {
        return Err("compaction status is not drained to the frontier".into());
    }
    let applied = state.applied.clone().ok_or("no applied view")?;
    let mut status: compaction::status::StepStatus = serde_json::from_str(
        state
            .status_template
            .as_deref()
            .ok_or("no wire status to report")?,
    )
    .map_err(|error| format!("stored status: {error}"))?;
    let id = request_id(&format!("{lineage}-cut"));
    status.request_id = id.clone();
    status.step_id = id.clone();
    status.now = now_ms();
    // The stored template predates the wire response's completion. Refresh its
    // delivery bound rather than reporting that earlier snapshot on a hook cut.
    status.served_through_ordinal = actor
        .service()
        .map_err(|error| error.to_string())?
        .served_through_ordinal;
    // The cut only aligns host history with an already-reported fold; repeated reports
    // are idempotent until a normal hook or step clears them.
    status.unserved_subjects = super::turn::wire_unserved(&state.unserved_subjects);
    status.after_ordinal = Some(frontier);
    status.messages.clear();
    status.more = false;
    status.newest = Some(compaction::status::MessageRef {
        ordinal: frontier,
        mid: sources[frontier as usize].mid.clone(),
    });
    status = status.with_last_applied(applied.compaction_id.clone(), applied.version);
    let call = CompactionCall {
        request_id: id,
        lineage_id: lineage.clone(),
        frontier,
        last_applied_view: Some(ViewRef {
            view_id: applied.view_id.clone(),
            version: applied.version,
            byte_length: applied.byte_length,
            sha256: applied.sha256.clone(),
        }),
        status: serde_json::to_value(&status).map_err(|error| error.to_string())?,
    };
    let snapshot = Snapshot {
        session_id: request.session_id.clone(),
        agent_id: request.agent_id.clone(),
        lineage_id: lineage,
        messages: sources
            .into_iter()
            .filter(|source| source.ordinal >= layout.first_ordinal)
            .collect(),
        prefix: layout.prefix,
        profile: plan.bundle.profile.clone(),
        profile_generation: plan.bundle.profile_generation.clone(),
        provider_generation: plan.bundle.provider_generation.clone(),
    };
    let service = CompactionCutService {
        journal: CutJournal::from_shared(lane.mids.shared_store())?,
        source: Arc::new(ClientSource {
            client,
            budget: lane.budgets.cut,
        }),
        timeout: lane.budgets.cut,
    };
    Ok(service.cut(&actor, &snapshot, request, &call).await)
}

/// `compaction.step` and immutable view reads through the lineage's own role client,
/// so the cut uses the same attested connection, plan and lineage as wire turns.
struct ClientSource {
    client: Arc<tokio::sync::Mutex<StepClient>>,
    budget: Duration,
}

#[async_trait]
impl CompactionSource for ClientSource {
    async fn compaction_step(&self, call: &CompactionCall) -> Result<Vec<u8>, String> {
        let status: compaction::status::StepStatus =
            serde_json::from_value(call.status.clone()).map_err(|error| error.to_string())?;
        self.client
            .lock()
            .await
            .raw_step(&status, self.budget)
            .await
            .map_err(|failure| format!("{failure:?}"))
    }

    async fn read_view(&self, _call: &CompactionCall, view: &ViewRef) -> Result<String, String> {
        let view = compaction::view::ViewRef {
            view_id: view.view_id.clone(),
            version: view.version,
            byte_length: view.byte_length,
            sha256: view.sha256.clone(),
        };
        self.client
            .lock()
            .await
            .read_view(&view, Instant::now() + self.budget)
            .await
            .map_err(|failure| format!("{failure:?}"))
    }
}
