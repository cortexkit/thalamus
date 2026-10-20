//! Native compaction aligns Claude Code with an already-checked asynchronous view.
//! It never calls a synchronous step transform or sends the host's history to MC.
use super::{turn, LaneInner, RuntimeSession, HARNESS_CLAUDE_CODE};
use crate::async_compaction::{
    self, admission,
    contract::{
        self,
        notice::{MarkerOutcome, ViewReady},
        ride::{RideCause, RideRequest},
    },
    model, ApplyCause, NativeTrigger,
};
use serde_json::{value::RawValue, Value};
use thalamus_core::{
    hook_cut::{CutRequest, CutResponse, PreparedCut, Range, Snapshot},
    mid::cc_step_state::Scope,
};
use thalamus_runner_core::compaction::{rides::RideCall, NoticeInput};

pub(super) async fn cut(lane: &LaneInner, request: CutRequest) -> CutResponse {
    let trigger = match NativeTrigger::parse(&request.trigger) {
        Ok(trigger) => trigger,
        Err(error) => return CutResponse::decline(error.to_string()),
    };
    let cause = ApplyCause::NativeCompact { trigger };
    thalamus_core::decision_log::timing::cause(cause.label());
    let deadline = tokio::time::Instant::now() + lane.budgets.cut;
    let result = tokio::time::timeout_at(deadline, try_cut(lane, &request, cause, deadline)).await;
    let answer = match result {
        Ok(Ok(answer)) => answer,
        Ok(Err(reason)) => CutResponse::decline(format!("{}: {reason}", cause.label())),
        Err(_) => CutResponse::decline(format!("{}: hook_deadline", cause.label())),
    };
    let applied = matches!(answer, CutResponse::Replacement { .. });
    lane.step_stats.native_cut(applied);
    if let CutResponse::Decline { decline } = &answer {
        tracing::warn!(reason=%decline,"native compaction declined; no upstream forwarding");
    }
    answer
}

async fn try_cut(
    lane: &LaneInner,
    request: &CutRequest,
    cause: ApplyCause,
    hook_deadline: tokio::time::Instant,
) -> Result<CutResponse, String> {
    let key = lane
        .mids
        .current_conversation_key(&request.session_id, request.agent_id.as_deref())
        .map_err(|e| format!("conversation lookup: {e:?}"))?;
    let head = lane
        .ledger
        .head(&key)
        .map_err(|e| e.to_string())?
        .ok_or("no admitted native session")?;
    let session = admission::session_string(&request.session_id, request.agent_id.as_deref());
    let reference = cortexkit_role_llm_runner::session_ref::session_ref(
        HARNESS_CLAUDE_CODE,
        &head.project,
        &session,
    );
    let runtime = lane
        .stored_runtime(&reference)?
        .ok_or("no established async session")?;
    let _gate = runtime.turn.lock().await;
    turn::recover_state_loss(lane, &runtime).await?;
    let scope = lane
        .ledger
        .current_scope(&head.project, &key)
        .map_err(|e| e.to_string())?;
    let held = lane
        .ledger
        .hold(scope.clone())
        .await
        .map_err(|e| e.to_string())?;
    turn::completion::settle(&held.actor(), hook_deadline).await?;
    turn::completion::reconcile_before_admission(&held.actor()).map_err(|e| e.to_string())?;
    let state = held.actor().lane().map_err(|e| e.to_string())?;
    let layout = state.snapshot.ok_or("no admitted wire layout")?;
    let context: turn::RenderContext = serde_json::from_str(
        state
            .status_template
            .as_deref()
            .ok_or("no validated render context")?,
    )
    .map_err(|_| "invalid validated render context")?;
    let sources = held.actor().sources().map_err(|e| e.to_string())?;
    if sources.is_empty() {
        return Err("empty source transcript".into());
    }
    let frozen = admission::served_all(&held.actor(), &sources).map_err(|e| e.to_string())?;
    let base: Value = serde_json::from_str(&context.envelope).map_err(|e| e.to_string())?;
    let model_id = base["model"].as_str().ok_or("validated model missing")?;
    let refresh = runtime
        .session
        .main_model()
        .map_err(|e| e.to_string())?
        .is_some_and(|old| old != model_id);
    let guidance = runtime
        .session
        .guidance(
            runtime.provider.as_ref(),
            &lane.module_id,
            model_id,
            request.agent_id.is_some(),
            refresh,
        )
        .await
        .map_err(|e| e.to_string())?;
    let envelope = model::append_guidance(context.envelope.as_bytes(), &guidance.text)
        .map_err(|e| e.to_string())?;
    let body =
        thalamus_core::replace_messages_array(&envelope, &frozen).map_err(|e| e.to_string())?;
    let mut transcript = model::transcript(&sources).map_err(|e| e.to_string())?;
    let pending_tool_loop = request
        .messages
        .iter()
        .rev()
        .find(|m| m.role == "assistant")
        .is_some_and(|m| !m.tool_use_ids.is_empty());
    if pending_tool_loop {
        for entry in &mut transcript {
            if entry.parts.iter().any(model::signed) {
                entry.completed_turn = false;
            }
        }
    }
    let unwritten = pending_tool_loop
        && thalamus_core::thinking_binding::is_prefix_bound_thinking_model(model_id)
        && base
            .get("thinking")
            .is_some_and(|thinking| thinking["type"] != "disabled");
    let harness = model::NativeHarness {
        cache: &lane.message_cache,
        sources: &sources,
        frozen: &frozen,
        body: &body,
        extended_ttl: context.extended_ttl,
        unwritten_prefix_binding: unwritten,
    };
    let notice = Announce {
        lane,
        runtime: &runtime,
        scope: &scope,
        sources: &sources,
        frozen: &frozen,
        model: model_id,
        window: context.window,
        body: &body,
        extended_ttl: context.extended_ttl,
    };
    let previous = lane.journal.load(&held.actor())?;
    let observed = previous
        .as_ref()
        .filter(|record| record.applied)
        .map(|record| (record.reply.view.version, record.range.to));
    turn::resolve_marker(&runtime, observed).map_err(stop_reason)?;
    if runtime
        .session
        .has_pending_marker()
        .map_err(|e| e.to_string())?
    {
        notice.send()?;
    }
    let snapshot = Snapshot {
        session_id: request.session_id.clone(),
        agent_id: request.agent_id.clone(),
        lineage_id: scope.lineage_id(),
        messages: sources
            .iter()
            .filter(|s| s.ordinal >= layout.first_ordinal)
            .cloned()
            .collect(),
        prefix: layout.prefix,
        profile: async_compaction::SERIALIZER_PROFILE.into(),
        profile_generation: "llm-runner@0.3.0/anthropic-messages".into(),
        provider_generation: format!("{}:compaction-provider@0.3.1", lane.module_id),
    };
    let mut fresh = false;
    if runtime.session.pending_version().is_some() {
        let old = runtime.session.applied_view().map(|v| v.view_version);
        turn::boundary(
            &runtime,
            &scope.lineage_id(),
            &transcript,
            &harness,
            &body,
            cause,
        )
        .map_err(stop_reason)?;
        fresh = runtime.session.applied_view().map(|v| v.view_version) != old;
    }
    if let Some(reply) = usable_cut(lane, &runtime, &held.actor(), &snapshot, request, fresh)? {
        notice.issued(&reply, cause)?;
        return Ok(reply);
    }
    report_unavailable_marker(&runtime)?;
    notice.send()?;
    let policy_wait = match runtime
        .session
        .recorded_setup()
        .map_err(|e| e.to_string())?
    {
        Some(contract::setup::SetupAnswer::Ready {
            ceiling: Some(policy),
            ..
        }) => policy.wait_ms,
        _ => 300000,
    };
    let deadline = hook_deadline
        .min(tokio::time::Instant::now() + std::time::Duration::from_millis(policy_wait));
    let wait = deadline
        .saturating_duration_since(tokio::time::Instant::now())
        .as_millis()
        .min(300000) as u64;
    if wait == 0 {
        return Err("hook_deadline".into());
    }
    let ride = RideRequest::new(&runtime.reference, RideCause::Ceiling, wait);
    let response = tokio::select! {
        biased;
        ended = turn::ride_until_delivered(&runtime, RideCall::call(runtime.provider.as_ref(), ride)) => match ended {
            turn::RideEnd::Answered(result) => Some(result),
            turn::RideEnd::Delivered => None,
        },
        _ = tokio::time::sleep_until(deadline) => None,
    };
    let unavailable = matches!(response, Some(Err(_)));
    if let Some(Ok(contract::ride::RideAnswer::View { view })) = response {
        runtime
            .session
            .intake(
                &ViewReady::for_view(&view),
                &view,
                &scope.lineage_id(),
                &transcript,
            )
            .map_err(|e| e.to_string())?;
    }
    loop {
        let old = runtime.session.applied_view().map(|v| v.view_version);
        turn::boundary(
            &runtime,
            &scope.lineage_id(),
            &transcript,
            &harness,
            &body,
            cause,
        )
        .map_err(stop_reason)?;
        fresh |= runtime.session.applied_view().map(|v| v.view_version) != old;
        if let Some(reply) = usable_cut(lane, &runtime, &held.actor(), &snapshot, request, fresh)? {
            notice.issued(&reply, cause)?;
            return Ok(reply);
        }
        report_unavailable_marker(&runtime)?;
        notice.send()?;
        if tokio::time::Instant::now() >= deadline {
            return Err(if unavailable {
                "provider_unavailable"
            } else {
                "view_timeout"
            }
            .into());
        }
        let _wait = thalamus_core::decision_log::timing::wait("compaction.wait_view", false);
        tokio::select! {_=runtime.ready.notified()=>{},_=tokio::time::sleep_until(deadline)=>{}}
    }
}
fn stop_reason(stop: turn::Stop) -> String {
    stop.0.reason().unwrap_or("native view refused").to_string()
}

fn usable_cut(
    lane: &LaneInner,
    runtime: &RuntimeSession,
    actor: &thalamus_core::mid::cc_step_state::LineageActor<'_>,
    snapshot: &Snapshot,
    request: &CutRequest,
    fresh: bool,
) -> Result<Option<CutResponse>, String> {
    let Some(view) = runtime.session.applied_view() else {
        return Ok(None);
    };
    let Some(cut) = &view.cut else {
        return Ok(None);
    };
    let end = cut
        .through_ordinal
        .checked_add(1)
        .ok_or("native cut overflow")?;
    let first = snapshot.messages.first().map_or(end, |s| s.ordinal);
    if end <= first {
        return Ok(None);
    }
    let rendered = actor.lane().map_err(|e| e.to_string())?.last_rendered_view;
    let pending = lane
        .journal
        .load(actor)?
        .is_some_and(|record| !record.applied && record.reply.view.version == view.view_version);
    if !fresh
        && !pending
        && rendered.as_ref().is_none_or(|generation| {
            generation.compaction_id != format!("async:{}", runtime.reference)
                || generation.version != view.view_version
        })
    {
        return Ok(None);
    }
    let mut messages: Vec<Box<RawValue>> = Vec::new();
    for range in view.ranges.iter().take_while(|range| range.to() <= end) {
        let contract::view::ViewRange::Replace { bytes, .. } = range else {
            return Err("native cut contains kept prefix".into());
        };
        messages
            .extend(serde_json::from_str::<Vec<Box<RawValue>>>(bytes).map_err(|e| e.to_string())?);
    }
    let head = format!(
        "[{}]",
        messages
            .iter()
            .map(|m| m.get())
            .collect::<Vec<_>>()
            .join(",")
    );
    let response = lane.journal.cut_prepared(
        actor,
        snapshot,
        request,
        PreparedCut {
            request_id: turn::request_id(&format!("{}-cut", scope_id(actor))),
            compaction_id: format!("async:{}", runtime.reference),
            version: view.view_version,
            range: Range { from: 0, to: end },
            head,
        },
    );
    Ok(matches!(response, CutResponse::Replacement { .. }).then_some(response))
}
fn scope_id(actor: &thalamus_core::mid::cc_step_state::LineageActor<'_>) -> String {
    actor.lineage_id()
}
fn report_unavailable_marker(runtime: &RuntimeSession) -> Result<(), String> {
    if let Some((version, cut)) = runtime.session.marker_due() {
        runtime
            .session
            .marker_outcome(version, &cut.cut_id, MarkerOutcome::Unknown)
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}
struct Announce<'a> {
    lane: &'a LaneInner,
    runtime: &'a RuntimeSession,
    scope: &'a Scope,
    sources: &'a [thalamus_core::mid::cc_step_state::SourceMessage],
    frozen: &'a [Box<RawValue>],
    model: &'a str,
    window: u64,
    body: &'a [u8],
    extended_ttl: bool,
}
impl Announce<'_> {
    fn issued(&self, reply: &CutResponse, cause: ApplyCause) -> Result<(), String> {
        if let CutResponse::Replacement { replacement } = reply {
            thalamus_core::decision_log::timing::view(replacement.view.version, cause.label());
            if let Some(view) = self
                .runtime
                .session
                .applied_view()
                .filter(|view| view.view_version == replacement.view.version)
            {
                if let Some(cut) = &view.cut {
                    self.runtime
                        .session
                        .marker_outcome(view.view_version, &cut.cut_id, MarkerOutcome::Deferred)
                        .map_err(|e| e.to_string())?;
                }
            }
        }
        self.send()
    }
    fn send(&self) -> Result<(), String> {
        let newest = self.sources.last().ok_or("empty native source history")?;
        let message = turn::notice_message(newest).map_err(|e| e.to_string())?;
        let current = self
            .runtime
            .session
            .current_plan()
            .and_then(|plan| model::assemble(self.sources, self.frozen, &plan))
            .and_then(|messages| {
                model::render(
                    self.body,
                    &messages,
                    self.extended_ttl,
                    &self.lane.message_cache,
                )
            });
        let bytes = current.as_ref().map(Vec::as_slice).unwrap_or(self.body);
        let estimate = self
            .lane
            .usage_store
            .estimate_request(&self.scope.conversation_key, bytes);
        thalamus_core::decision_log::timing::estimate(estimate);
        let notice = self
            .runtime
            .session
            .advanced(NoticeInput {
                lineage: &self.scope.lineage_id(),
                descent: None,
                through_ordinal: newest.ordinal,
                read_entry: &message,
                est_tokens: estimate.tokens,
                model: self.model,
                window: Some(self.window),
                last_usage: None,
            })
            .map_err(|e| e.to_string())?;
        self.lane.notice_wake.notify_one();
        self.lane.step_stats.view_events(&notice.events);
        Ok(())
    }
}
