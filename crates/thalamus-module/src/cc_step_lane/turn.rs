//! One wire turn through the step lane. See the module documentation in
//! `cc_step_lane.rs` for the order of stages and why each refuses rather than
//! forwarding the client's own request.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use cortexkit_role_compaction_provider as compaction;
use cortexkit_role_step_transform_provider as transform;
use serde_json::{value::RawValue, Map, Value};
use thalamus_core::{
    hook_cut::InstalledView,
    mid::cc_step_state::{
        AppliedView, FrozenAnswer, HeldActor, LaneState, MessageOutcome, NotAppliedView,
        PendingNotice, ServedMessage, SourceMessage, StepFence, StepRecord, SubjectOutcome,
        UnservedHook, UnservedSubject,
    },
    AtomicCommandBind, BoundCommand, MessageFps, TransformInput, TransformOutcome, TransformResult,
    TransformSurfaceState,
};

use super::{
    delivery::TurnPublication, failure_outcome, now_ms, refusal, render, LaneInner,
    HARNESS_CLAUDE_CODE, SERIALIZER_PROFILE,
};
use crate::cc_step_codec::{self, IngestMessage};
use crate::step_contract::{adapters, Failure, StepClient};

#[path = "completion.rs"]
pub(super) mod completion;
#[path = "freshness.rs"]
pub(super) mod freshness;
#[path = "prefix.rs"]
pub(super) mod prefix;

/// Request ids must never repeat within a lineage; the clock alone is not enough when
/// two pages are built in the same millisecond.
static NEXT_REQUEST: AtomicU64 = AtomicU64::new(0);

pub(super) fn request_id(prefix: &str) -> String {
    format!(
        "{prefix}-{}-{}",
        now_ms(),
        NEXT_REQUEST.fetch_add(1, Ordering::Relaxed)
    )
}

fn magic_context_composition(module_id: &str) -> Map<String, Value> {
    let mut compaction = Map::new();
    compaction.insert("provider".into(), Value::String(module_id.to_string()));
    let mut composition = Map::new();
    composition.insert("compaction".into(), Value::Object(compaction));
    composition
}

fn sha256(bytes: &[u8]) -> String {
    compaction::view::sha256(bytes)
}

/// Why a turn stopped. The caller attaches whatever conversation key it had resolved
/// by then, so refusals are still attributed to the right conversation in diagnostics.
pub(super) struct Stop(TransformOutcome, LastView);

/// Whether a stop may still be served from the last view (Magic Context's rule for a
/// step it did not answer in time or at all).
#[derive(Clone, Copy, PartialEq, Eq)]
enum LastView {
    Never,
    Admissible,
}

impl From<Failure> for Stop {
    fn from(failure: Failure) -> Self {
        role_stop("step", failure)
    }
}

/// A role call that failed. Only failures that mean Magic Context did not answer this
/// step in time (an outage, a busy provider, a transient error, a timeout, a late,
/// superseded or stale answer, or a wait
/// on the final page) may fall back to the last view. An explicit refusal, an
/// integrity failure on an answer, and an error code this gateway does not know all
/// refuse the turn.
fn role_stop(stage: &str, failure: Failure) -> Stop {
    let last_view = match &failure {
        Failure::Unavailable { .. } => LastView::Admissible,
        Failure::Refused { code, .. }
            if matches!(
                code.as_str(),
                "transient"
                    | "provider_busy"
                    | "late"
                    | "superseded_request"
                    | "stale_version"
                    | "range_inverted"
                    | "range_beyond_newest"
                    | "final_page_wait"
            ) =>
        {
            LastView::Admissible
        }
        _ => LastView::Never,
    };
    Stop(failure_outcome(stage, failure), last_view)
}

fn fence(reason: impl Into<String>) -> Stop {
    Stop(
        TransformOutcome::RawOnlyFence(reason.into()),
        LastView::Never,
    )
}

fn unavailable(reason: impl Into<String>) -> Stop {
    Stop(
        TransformOutcome::Unavailable(reason.into()),
        LastView::Never,
    )
}

pub(super) async fn apply(lane: &LaneInner, input: &TransformInput) -> TransformResult {
    super::profile::measure(
        input.wire_message_count,
        input.body.len(),
        apply_inner(lane, input),
    )
    .await
}

async fn apply_inner(lane: &LaneInner, input: &TransformInput) -> TransformResult {
    thalamus_core::decision_log::timing::activate();
    #[cfg(test)]
    let _phase = super::benchmark::phase(super::benchmark::OTHER);
    let _profile = super::profile::phase(super::profile::OTHER);
    let agent_id = input.agent_id.as_deref();
    let pre_key = lane
        .mids
        .current_conversation_key(&input.session_id, agent_id)
        .ok();
    let Some(project) = input.project_root.clone() else {
        return refusal(
            TransformOutcome::RawOnlyFence("project scope missing".into()),
            pre_key,
            None,
        );
    };
    let Some(pre_key) = pre_key else {
        return refusal(
            TransformOutcome::Unavailable("lineage store unreadable".into()),
            None,
            None,
        );
    };
    let prepared = match prepare(lane, input, &project, &pre_key).await {
        Ok(prepared) => prepared,
        Err(Stop(outcome, _)) => return refusal(outcome, Some(pre_key), None),
    };
    let Prepared {
        held,
        logical,
        resolved,
        bound,
        snapshot_prefix,
        first_ordinal,
        wire_raw,
        installed,
        known,
        native,
    } = prepared;
    let key = resolved.conversation_key.clone();
    let lineage_request = input.request_stamp.as_ref().and_then(|stamp| {
        lane.commands.response_observations.begin_request(
            &key,
            stamp.request_sequence,
            now_ms() as i64,
        )
    });
    let mut result = match run(
        lane,
        input,
        &project,
        held,
        &key,
        logical,
        snapshot_prefix,
        first_ordinal,
        wire_raw,
        installed,
        known,
        native,
        lineage_request.as_ref(),
    )
    .await
    {
        Ok(result) => result,
        Err(Stop(outcome, _)) => refusal(outcome, Some(key.clone()), Some(key.clone())),
    };
    if let Some(request) = lineage_request.as_ref() {
        if let Ok(scope) = lane.ledger.current_scope(&project, &key) {
            result.dispatch_observer = Some(prefix::observe(
                result.dispatch_observer.take(),
                request.outgoing_recorder(),
                scope.lineage_id(),
            ));
        }
    }
    result.lineage_request = lineage_request;
    publish_ready(lane, bound.as_ref());
    result
}

struct Prepared<'a> {
    held: HeldActor,
    logical: Vec<Vec<u8>>,
    resolved: thalamus_core::mid::store::ResolvedLineage,
    bound: Option<BoundCommand>,
    snapshot_prefix: Vec<Vec<u8>>,
    first_ordinal: u64,
    /// The original request bytes of each logical message the wire carried, keyed by
    /// logical index, for provenance.
    wire_raw: Vec<(usize, &'a RawValue)>,
    installed: Option<InstalledView>,
    known: Vec<SourceMessage>,
    native: Vec<IngestMessage>,
}

/// Ingest, recognise an installed hook head, and classify the lineage.
async fn prepare<'a>(
    lane: &LaneInner,
    input: &'a TransformInput,
    project: &str,
    pre_key: &str,
) -> Result<Prepared<'a>, Stop> {
    #[cfg(test)]
    let _phase = super::benchmark::phase(super::benchmark::INGEST);
    let _profile = super::profile::phase(super::profile::INGEST);
    let original = cc_step_codec::request_messages(&input.body)
        .map_err(|error| fence(format!("native decode: {error}")))?;
    let mut ingested = {
        let mut cache = lane
            .message_cache
            .lock()
            .map_err(|_| unavailable("message cache poisoned"))?;
        original
            .iter()
            .map(|raw| cache.ingest(raw))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| fence(format!("native decode: {error}")))?
    };
    if ingested.len() != input.wire_message_count {
        return Err(fence("native message count differs from the wire array"));
    }
    let observed: Vec<Vec<u8>> = ingested
        .iter()
        .map(|message| message.raw().get().as_bytes().to_vec())
        .collect();

    // The installed hook head stands for source history that the ledger already holds.
    // Recognising it first keeps that synthetic text out of ingest and keeps the legacy
    // classifier from mistaking a cut for a `/clear`.
    let pre_scope = lane
        .ledger
        .current_scope(project, pre_key)
        .map_err(|error| unavailable(format!("step ledger: {error}")))?;
    let held = lane
        .ledger
        .hold(pre_scope)
        .await
        .map_err(|error| unavailable(format!("step ledger: {error}")))?;
    completion::reconcile_before_admission(&held.actor()).map_err(ledger_error)?;
    let (installed, known) = {
        #[cfg(test)]
        let _phase = super::benchmark::phase(super::benchmark::LEDGER);
        let _profile = super::profile::phase(super::profile::LEDGER);
        lane.journal
            .recover(&held.actor(), &observed)
            .map_err(|error| match error.strip_prefix("source ledger: ") {
                Some(source_error) => unavailable(format!("step ledger: {source_error}")),
                None => fence(format!("compaction hook recovery: {error}")),
            })?
    };
    let (head_len, first_ordinal) = match &installed {
        Some(view) => (
            view.prefix_len,
            view.kept
                .first()
                .map_or(view.range.to, |source| source.ordinal),
        ),
        None => (0, 0),
    };
    let mut logical: Vec<Vec<u8>> = Vec::new();
    if installed.is_some() {
        logical.extend(
            known
                .iter()
                .filter(|source| source.ordinal < first_ordinal)
                .map(|source| source.ingest.clone()),
        );
        if logical.len() as u64 != first_ordinal {
            return Err(fence("covered source history is incomplete"));
        }
    }
    let wire_start = logical.len();
    let wire_raw = (head_len..observed.len())
        .map(|index| (wire_start + index - head_len, original[index]))
        .collect();
    let snapshot_prefix = observed[..head_len].to_vec();
    logical.extend(observed.into_iter().skip(head_len));

    // Claude Code can resend identical text as a scalar after removing the text
    // block that carried cache_control. Compare against the original ledger bytes
    // so this transport-only change cannot re-pin a MID or fork the lineage.
    // Keep the current native form separately for rendering; never update the ledger.
    let retained = if known.is_empty() {
        held.actor().retained_sources().map_err(ledger_error)?
    } else {
        Vec::new()
    };
    let comparison = if known.is_empty() { &retained } else { &known };
    for (bytes, source) in logical.iter_mut().zip(comparison) {
        if super::source::same_source(&source.ingest, bytes) {
            bytes.clone_from(&source.ingest);
        }
    }
    let _fingerprint = super::profile::phase(super::profile::FINGERPRINT);
    let digests: Vec<String> =
        logical[..wire_start]
            .iter()
            .map(|bytes| sha256(bytes))
            .chain(logical[wire_start..].iter().zip(&ingested[head_len..]).map(
                |(bytes, message)| {
                    if bytes == message.raw().get().as_bytes() {
                        message.ingest_digest().to_string()
                    } else {
                        sha256(bytes)
                    }
                },
            ))
            .collect();
    let mut cache = lane
        .message_cache
        .lock()
        .map_err(|_| unavailable("message cache poisoned"))?;
    let fps = logical
        .iter()
        .zip(digests)
        .map(|(bytes, digest)| {
            let parsed = cache
                .parse(bytes)
                .map_err(|error| fence(format!("native message: {error}")))?;
            Ok(MessageFps {
                content_fp: parsed.content_fp.clone(),
                identity_fp: Some(digest),
            })
        })
        .collect::<Result<Vec<_>, Stop>>()?;
    drop(cache);
    let now = now_ms() as i64;
    let command = atomic_command_bind(input, now);
    drop(_fingerprint);
    let _mid = super::profile::phase(super::profile::MID);
    let (resolved, bound) = lane
        .mids
        .resolve_and_assign_fps_with_command(
            &input.session_id,
            input.agent_id.as_deref(),
            &fps,
            now,
            command.map(|candidate| (&*lane.commands.commands, candidate)),
            input
                .instance_map
                .as_ref()
                .zip(input.instance_token.as_deref()),
        )
        .map_err(|error| unavailable(format!("lineage: {error:?}")))?;
    record_hop(lane, input, &resolved);
    ingested.drain(..head_len);
    Ok(Prepared {
        held,
        logical,
        resolved,
        bound,
        snapshot_prefix,
        first_ordinal,
        wire_raw,
        installed,
        known,
        native: ingested,
    })
}

/// Record the old and new conversation keys for diagnosis. A recorded replacement
/// alone cannot authorize inheritance: the provider requires unchanged source bytes
/// and message ids at the same ordinals, bounded by retained_provider_context.
fn record_hop(
    lane: &LaneInner,
    input: &TransformInput,
    resolved: &thalamus_core::mid::store::ResolvedLineage,
) {
    let Some((observations, edges)) = lane.descent.as_ref() else {
        return;
    };
    let Some(prior) = resolved.prior.as_ref() else {
        observations.clear(&input.session_id, input.agent_id.as_deref());
        return;
    };
    let observed = input.request_stamp.as_ref().is_some_and(|stamp| {
        observations.claim(
            &input.session_id,
            input.agent_id.as_deref(),
            stamp.request_sequence,
        )
    });
    let hop = thalamus_core::descent_edge::Hop {
        prior_key: prior.conversation_key.clone(),
        prior_epoch: prior.epoch,
        new_key: resolved.conversation_key.clone(),
        new_epoch: resolved.epoch,
        compaction_observed: observed,
    };
    if let Err(error) = edges.record_hop(&input.session_id, &hop, now_ms() as i64) {
        tracing::warn!(target: "transform", "recording a lineage hop failed: {error:?}");
    }
}

fn atomic_command_bind(input: &TransformInput, now_ms: i64) -> Option<AtomicCommandBind<'_>> {
    let project_root = input.project_root.as_deref()?;
    if !std::path::Path::new(project_root).is_absolute() {
        return None;
    }
    let instance_token = input.instance_token.as_deref()?;
    let stamp = input.request_stamp.as_ref()?;
    Some(AtomicCommandBind {
        instance_token,
        request_boot_id: &stamp.boot_id,
        request_sequence: stamp.request_sequence,
        project_root,
        harness: HARNESS_CLAUDE_CODE,
        now_ms,
    })
}

fn publish_ready(lane: &LaneInner, bound: Option<&BoundCommand>) {
    let Some(bound) = bound else {
        return;
    };
    let now = now_ms() as i64;
    match lane.commands.commands.publish_ready(&bound.command_id, now) {
        Ok(true) => lane.commands.wake.wake(&bound.command_id),
        Ok(false) => {}
        Err(error) => lane
            .commands
            .commands
            .stats()
            .record_error(format!("publish ready: {error:?}"), now),
    }
}

fn ledger_error(error: thalamus_core::mid::cc_step_state::Error) -> Stop {
    match error {
        thalamus_core::mid::cc_step_state::Error::Store(error) => {
            unavailable(format!("step ledger: {error}"))
        }
        thalamus_core::mid::cc_step_state::Error::Refused(reason) => {
            fence(format!("step ledger refused: {reason:?}"))
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run(
    lane: &LaneInner,
    input: &TransformInput,
    project: &str,
    mut held: HeldActor,
    key: &str,
    mut logical: Vec<Vec<u8>>,
    snapshot_prefix: Vec<Vec<u8>>,
    first_ordinal: u64,
    wire_raw: Vec<(usize, &RawValue)>,
    installed: Option<InstalledView>,
    mut known: Vec<SourceMessage>,
    native: Vec<IngestMessage>,
    lineage_request: Option<&thalamus_core::LineageRequest>,
) -> Result<TransformResult, Stop> {
    #[cfg(test)]
    let _phase = super::benchmark::phase(super::benchmark::LEDGER);
    let _profile = super::profile::phase(super::profile::LEDGER);
    let mut diverged_under_view = false;
    // The classifier may have moved this conversation to a new key (a `/clear` or a
    // rewritten history). Release the old lineage before taking the new one, so two
    // turns can never wait on each other's lineages.
    if held.scope().conversation_key != key {
        // Remember whether the history the old lineage's view covered changed: with Magic
        // Context unavailable, such a change cannot fall back to any view.
        diverged_under_view |= diverges_under_view(&held, &known, &logical)?;
        let provider_parent = retained_provider_context(lane, &held, &known, &logical)?;
        let scope = lane
            .ledger
            .fork(held.scope(), key, provider_parent.clone())
            .map_err(ledger_error)?;
        drop(held);
        held = lane.ledger.hold(scope).await.map_err(ledger_error)?;
        completion::reconcile_before_admission(&held.actor()).map_err(ledger_error)?;
        known = held.actor().sources().map_err(ledger_error)?;
    }

    // Admit new source messages. Known ones must match their immutable ingest exactly;
    // a history the classifier kept under one key but that no longer matches (a trailing
    // edit) moves to a fresh lineage instead of overwriting admitted bytes.
    let matched = known
        .iter()
        .zip(&logical)
        .take_while(|(source, bytes)| &source.ingest == *bytes)
        .count();
    // A request that is an exact prefix of admitted history (Claude Code re-sending a
    // truncated array, as its side requests and rewinds do) needs no new lineage: it is
    // served from the same sources, cut at its own length. Only a real divergence forks.
    let truncated = matched == logical.len() && matched < known.len();
    // A side request: Claude Code re-sends the prior array with only its last message
    // replaced (the same shape the MID store's trailing-swap guard keeps under one key).
    // It is served against this lineage without admitting the swapped message, so the
    // main conversation's next turn continues the same lineage, unforked.
    let side_request =
        known.len() >= 2 && logical.len() == known.len() && matched + 1 == known.len();
    if side_request {
        let swapped = logical.split_off(matched);
        return serve_last_view(
            lane,
            input,
            held,
            key,
            &known,
            matched,
            &swapped,
            false,
            "side request",
            Some((first_ordinal, &native)),
            None,
        );
    }
    if matched < known.len() && !truncated {
        diverged_under_view |= diverges_under_view(&held, &known, &logical)?;
        if installed.is_some() {
            return Err(fence(
                "installed hook view no longer matches source history",
            ));
        }
        let provider_parent = retained_provider_context(lane, &held, &known, &logical)?;
        let forked = lane
            .ledger
            .fork(held.scope(), key, provider_parent)
            .map_err(ledger_error)?;
        drop(held);
        held = lane.ledger.hold(forked).await.map_err(ledger_error)?;
        completion::reconcile_before_admission(&held.actor()).map_err(ledger_error)?;
        known.clear();
    }
    let sources = admit(&held, known, &logical, &wire_raw)?;
    let completion =
        completion::open(lane, &held, &sources[..logical.len()]).map_err(ledger_error)?;
    let lineage = held.actor().lineage_id();
    // Forks already committed their provider context with the child head; only a
    // lineage's first unforked admission needs to assign its initial session here.
    if lane
        .provider_contexts
        .load(&lineage)
        .map_err(|error| unavailable(format!("provider context: {error}")))?
        .is_none()
    {
        lane.provider_contexts
            .get_or_insert(
                &lineage,
                thalamus_core::mid::provider_context::ProviderContext::fresh(&lineage),
            )
            .map_err(|error| unavailable(format!("provider context: {error}")))?;
    }
    // prepare already normalized this request. Check that its source-message count
    // and bytes match the admitted history, so the compaction hook sees the same
    // ordered snapshot without decoding and hashing every message twice more.
    // A truncated request must not serve source messages beyond its own array.
    let carried = &sources[..logical.len()];
    prove_layout(
        input.wire_message_count,
        snapshot_prefix.len(),
        first_ordinal,
        carried,
        &logical,
    )?;

    // Remember the wire layout (installed head, first source ordinal) for the compaction
    // hook, and make a view the hook installed (recovered above from the cut journal) the
    // lineage's applied view if it is newer than the one it has.
    held.actor()
        .update_lane(|lane_state| {
            lane_state.snapshot = Some(thalamus_core::mid::cc_step_state::WireSnapshot {
                prefix: snapshot_prefix.clone(),
                first_ordinal,
            });
            if let Some(view) = installed.as_ref() {
                if lane_state
                    .applied
                    .as_ref()
                    .is_none_or(|applied| applied.version < view.view.version)
                {
                    lane_state.applied = Some(AppliedView {
                        compaction_id: view.compaction_id.clone(),
                        version: view.view.version,
                        view_id: view.view.view_id.clone(),
                        byte_length: view.view.byte_length,
                        sha256: view.view.sha256.clone(),
                        range_from: view.range.from,
                        range_to: view.range.to,
                        bytes: view.view_bytes.clone(),
                    });
                }
            }
            Ok(())
        })
        .map_err(ledger_error)?;

    #[derive(serde::Deserialize)]
    struct Model<'a> {
        model: &'a str,
    }
    let body: Model<'_> = serde_json::from_slice(&input.body)
        .map_err(|error| fence(format!("request body: {error}")))?;
    let model = body.model.to_string();
    let carried = carried.len();
    let client = match client_for(lane, &held, project, &model, &sources).await {
        Ok(client) => client,
        Err(Stop(outcome, LastView::Admissible)) => {
            return last_view_or_refuse(
                lane,
                input,
                held,
                key,
                &sources,
                carried,
                diverged_under_view,
                outcome,
                Some((first_ordinal, &native)),
                Some(completion),
            );
        }
        Err(stop) => return Err(stop),
    };
    let mut client = client.lock().await;

    #[cfg(test)]
    let _phase = super::benchmark::phase(super::benchmark::OTHER);
    let _profile = super::profile::phase(super::profile::OTHER);
    run_hooks(
        lane,
        &held,
        &client,
        &sources[..carried],
        &sources.newly_admitted,
    )
    .await?;
    let notice = match step(
        lane,
        input,
        &held,
        &mut client,
        key,
        &sources,
        lineage_request,
    )
    .await
    {
        Ok(notice) => notice,
        Err(Stop(outcome, LastView::Admissible)) => {
            drop(client);
            return last_view_or_refuse(
                lane,
                input,
                held,
                key,
                &sources,
                carried,
                diverged_under_view,
                outcome,
                Some((first_ordinal, &native)),
                Some(completion),
            );
        }
        Err(stop) => return Err(stop),
    };
    let lane_state = held.actor().lane().map_err(ledger_error)?;
    let (bytes, served) = render_turn(
        lane,
        input,
        &held,
        &lane_state,
        &sources,
        carried,
        &[],
        Some((first_ordinal, &native)),
    )?;
    let applied = lane_state
        .applied
        .clone()
        .ok_or_else(|| fence("no applied view"))?;
    let provider_generation = client
        .plan()
        .map(|plan| plan.bundle.provider_generation.clone())?;
    drop(client);

    let channel2_directive = notice.map(|notice| thalamus_core::Channel2Directive {
        text: notice.text,
        directive_id: notice.directive_id,
    });
    let response_reduce_sink = response_sink(lane, &lineage);
    let publication = TurnPublication {
        request_id: request_id(&format!("{lineage}-send")),
        input_digest: sha256(&input.body),
        view: applied.generation(),
        published_view: compaction::notice::PublishedView {
            view_id: applied.view_id.clone(),
            version: applied.version,
        },
        source_mids: served,
        provider_generation,
        notice: channel2_directive
            .as_ref()
            .map(|directive| directive.directive_id.clone()),
        held,
    };
    Ok(completion::attach(
        TransformResult {
            outcome: TransformOutcome::Rewritten(bytes),
            conversation_key: Some(key.to_string()),
            resolved_conversation_key: Some(key.to_string()),
            // Active only when the request advertises the authorized ctx_reduce tool. On an
            // Active surface the proxy sends the full guidance variant and watches the
            // response for ctx_reduce calls; otherwise it sends the no-reduce variant and
            // watches nothing.
            surface_state: if input.tool_present {
                TransformSurfaceState::Active
            } else {
                TransformSurfaceState::Inactive
            },
            row_version: None,
            send_permit: None,
            lineage_request: None,
            channel2_directive,
            response_reduce_sink: Some(response_reduce_sink),
            dispatch_observer: Some(thalamus_core::transform::DispatchHandle(Box::new(
                publication,
            ))),
        },
        completion,
    ))
}

fn retained_provider_context(
    lane: &LaneInner,
    held: &HeldActor,
    known: &[SourceMessage],
    logical: &[Vec<u8>],
) -> Result<Option<thalamus_core::mid::provider_context::ProviderContext>, Stop> {
    use thalamus_core::mid::provider_context::{Descent, ProviderContext};
    let retained = known
        .iter()
        .zip(logical)
        .take_while(|(source, bytes)| source.ingest == **bytes)
        .last();
    let Some((last, _)) = retained else {
        return Ok(None);
    };
    let lineage = held.actor().lineage_id();
    let previous = lane
        .provider_contexts
        .load(&lineage)
        .map_err(|error| unavailable(format!("provider context: {error}")))?;
    // Older gateways used the conversation key as the provider session. Recover
    // that session from LaneState.status_template, the last persisted step status,
    // so the inherited prefix still belongs to the provider's actual conversation.
    let session = match previous {
        Some(context) => context.session,
        None => held
            .actor()
            .lane()
            .map_err(ledger_error)?
            .status_template
            .and_then(|template| serde_json::from_str::<Value>(&template).ok())
            .and_then(|value| value["session"].as_str().map(str::to_owned))
            .unwrap_or_else(|| lineage.clone()),
    };
    Ok(Some(ProviderContext {
        session,
        descends_from: Some(Descent {
            lineage_id: lineage,
            through_ordinal: last.ordinal,
        }),
    }))
}

fn prove_layout(
    wire_count: usize,
    prefix_count: usize,
    first_ordinal: u64,
    sources: &[SourceMessage],
    logical: &[Vec<u8>],
) -> Result<(), Stop> {
    if sources.len() != logical.len()
        || first_ordinal as usize > sources.len()
        || wire_count != prefix_count + sources.len() - first_ordinal as usize
    {
        return Err(fence("wire layout: snapshot pin count mismatch"));
    }
    if !sources
        .iter()
        .zip(logical)
        .all(|(source, bytes)| source.ingest == *bytes)
    {
        return Err(fence("wire layout: snapshot source bytes mismatch"));
    }
    Ok(())
}

/// Whether the history the lineage's applied view covered differs from this request:
/// the first source the request changes lies inside the view's range.
fn diverges_under_view(
    held: &HeldActor,
    sources: &[SourceMessage],
    logical: &[Vec<u8>],
) -> Result<bool, Stop> {
    let actor = held.actor();
    let matched = sources
        .iter()
        .zip(logical)
        .take_while(|(source, bytes)| &source.ingest == *bytes)
        .count() as u64;
    Ok(actor
        .lane()
        .map_err(ledger_error)?
        .applied
        .is_some_and(|view| matched < view.range_to))
}

/// Magic Context did not answer this step (an outage, a timeout, a late or stale
/// answer). Its compaction contract keeps the last view: an append past the covered
/// range is served as that view plus the new raw tail. A change inside the covered range
/// needs Magic Context and is refused (retryably), keeping the original reason.
#[allow(clippy::too_many_arguments)]
fn last_view_or_refuse(
    lane: &LaneInner,
    input: &TransformInput,
    held: HeldActor,
    key: &str,
    sources: &[SourceMessage],
    carried: usize,
    diverged_under_view: bool,
    outcome: TransformOutcome,
    native: Option<(u64, &[IngestMessage])>,
    completion: Option<completion::Sink>,
) -> Result<TransformResult, Stop> {
    let reason = outcome
        .reason()
        .unwrap_or("magic context unavailable")
        .to_string();
    if diverged_under_view {
        return Err(Stop(outcome, LastView::Never));
    }
    tracing::warn!(target: "transform", "serving the last view: {reason}");
    serve_last_view(
        lane,
        input,
        held,
        key,
        sources,
        carried,
        &[],
        true,
        &reason,
        native,
        completion,
    )
}

/// Serve the lineage's applied view plus the carried sources after its range (and any
/// `extra` raw messages that were never admitted), with no role call. With `freeze`,
/// carried messages that never got a hook answer are frozen unavailable first, so a later
/// turn replays exactly the raw bytes served now instead of tagging them afterwards.
/// Before any view exists the request is served unchanged, but only with proof that it
/// fits the window.
#[allow(clippy::too_many_arguments)]
fn serve_last_view(
    lane: &LaneInner,
    input: &TransformInput,
    held: HeldActor,
    key: &str,
    sources: &[SourceMessage],
    carried: usize,
    extra: &[Vec<u8>],
    freeze: bool,
    why: &str,
    native: Option<(u64, &[IngestMessage])>,
    completion: Option<completion::Sink>,
) -> Result<TransformResult, Stop> {
    // Fallbacks reuse the row opened after storing source messages. A side request
    // replaces the last message without admitting it, so it must open its row here.
    let completion = match completion {
        Some(completion) => completion,
        None => completion::open(lane, &held, &sources[..carried]).map_err(ledger_error)?,
    };
    let state = held.actor().lane().map_err(ledger_error)?;
    let Some(applied) = state.applied.clone() else {
        if !fits_window(lane, input, key) {
            return Err(unavailable(format!(
                "{why}: no view yet, and no measured proof that the request fits the window"
            )));
        }
        if freeze {
            let identity = thalamus_core::mid::cc_step_state::ViewGeneration {
                compaction_id: "identity".into(),
                version: 0,
            };
            freeze_unavailable(lane, &held, &sources[..carried], sources, &identity, why)?;
        }
        let mut result = refusal(
            TransformOutcome::Passthrough,
            Some(key.to_string()),
            Some(key.to_string()),
        );
        result.surface_state = TransformSurfaceState::Inactive;
        return Ok(completion::attach(result, completion));
    };
    if applied.range_to as usize > carried {
        return Err(unavailable(format!(
            "{why}: the last view covers messages this request does not carry"
        )));
    }
    if freeze {
        freeze_unavailable(
            lane,
            &held,
            &sources[applied.range_to as usize..carried],
            sources,
            &applied.generation(),
            why,
        )?;
    }
    let (bytes, served) = render_turn(lane, input, &held, &state, sources, carried, extra, native)?;
    // A side request is not a turn of the conversation, so it carries no notice and its
    // dispatch acknowledges none.
    let channel2_directive = state
        .notice
        .clone()
        .filter(|_| extra.is_empty())
        .map(|notice| thalamus_core::Channel2Directive {
            text: notice.text,
            directive_id: notice.directive_id,
        });
    let lineage = held.actor().lineage_id();
    let response_reduce_sink = response_sink(lane, &lineage);
    let publication = TurnPublication {
        request_id: request_id(&format!("{lineage}-send")),
        input_digest: sha256(&input.body),
        view: applied.generation(),
        published_view: compaction::notice::PublishedView {
            view_id: applied.view_id.clone(),
            version: applied.version,
        },
        source_mids: served,
        provider_generation: lane.expected_bundle.provider_generation.clone(),
        notice: channel2_directive
            .as_ref()
            .map(|directive| directive.directive_id.clone()),
        held,
    };
    Ok(completion::attach(
        TransformResult {
            outcome: TransformOutcome::Rewritten(bytes),
            conversation_key: Some(key.to_string()),
            resolved_conversation_key: Some(key.to_string()),
            surface_state: if input.tool_present {
                TransformSurfaceState::Active
            } else {
                TransformSurfaceState::Inactive
            },
            row_version: None,
            send_permit: None,
            lineage_request: None,
            channel2_directive,
            response_reduce_sink: Some(response_reduce_sink),
            dispatch_observer: Some(thalamus_core::transform::DispatchHandle(Box::new(
                publication,
            ))),
        },
        completion,
    ))
}

fn response_sink(
    lane: &LaneInner,
    lineage: &str,
) -> thalamus_core::reduce_intercept::ResponseReduceSink {
    let client = lane
        .clients
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(lineage)
        .cloned();
    lane.reduce_queue.capture(lineage.to_string(), client)
}

/// Proof that an unchanged request fits: the conversation's last provider-measured
/// usage, scaled to this request's size, plus a 10% margin, must be within `usable_hard`
/// less this request's `max_tokens`. With no measurement there is no proof. Magic
/// Context ships its fit check only in its JavaScript host adapter, not in the Rust
/// role crates this gateway uses, so this is the gateway's own estimate.
fn fits_window(lane: &LaneInner, input: &TransformInput, key: &str) -> bool {
    let Some(max_tokens) = serde_json::from_slice::<Value>(&input.body)
        .ok()
        .and_then(|body| body["max_tokens"].as_u64())
    else {
        return false;
    };
    let budget = input.geometry.usable_hard.saturating_sub(max_tokens);
    lane.usage_store
        .estimate_tokens_for(key, input.body.len() as u64)
        .is_some_and(|estimate| estimate.saturating_add(estimate / 10) <= budget)
}

/// Freeze every not-yet-answered message among `served` as unavailable, as the step
/// lane does for a hook that cannot complete: the whole message, never part of it.
fn freeze_unavailable(
    lane: &LaneInner,
    held: &HeldActor,
    served: &[SourceMessage],
    all: &[SourceMessage],
    view: &thalamus_core::mid::cc_step_state::ViewGeneration,
    reason: &str,
) -> Result<(), Stop> {
    let actor = held.actor();
    let steps = actor.steps().map_err(ledger_error)?;
    let mut cache = lane
        .message_cache
        .lock()
        .map_err(|_| unavailable("message cache poisoned"))?;
    let tool_names = super::tool_names::index(all, &mut cache);
    for source in served {
        let existing = steps
            .iter()
            .find(|step| step.fence.source_mid == source.mid);
        if existing.is_some_and(|step| step.answer.is_some()) {
            continue;
        }
        let step_fence = match existing {
            Some(step) => step.fence.clone(),
            None => {
                let message = cache
                    .parse(&source.ingest)
                    .map_err(|error| fence(format!("source message: {error}")))?;
                let parts: Vec<String> =
                    render::subjects(&message.value, |id| tool_names.get(id).cloned())
                        .into_iter()
                        .map(|spec| spec.part)
                        .collect();
                if parts.is_empty() {
                    continue;
                }
                StepFence {
                    request_id: format!("{}-hook-{}", actor.lineage_id(), source.ordinal),
                    source_mid: source.mid.clone(),
                    input_digest: sha256(&source.ingest),
                    declaration_generation: lane.expected_bundle.provider_generation.clone(),
                    view: view.clone(),
                    parts,
                }
            }
        };
        actor.begin_step(step_fence.clone()).map_err(ledger_error)?;
        actor
            .freeze_step_with_served(
                &step_fence,
                FrozenAnswer {
                    wire: Vec::new(),
                    outcome: MessageOutcome::Unavailable {
                        reason: reason.to_string(),
                    },
                },
                None,
            )
            .map_err(ledger_error)?;
    }
    Ok(())
}

struct Admissions {
    sources: Vec<SourceMessage>,
    newly_admitted: std::collections::HashSet<String>,
}

impl std::ops::Deref for Admissions {
    type Target = [SourceMessage];

    fn deref(&self) -> &Self::Target {
        &self.sources
    }
}

fn admit(
    held: &HeldActor,
    mut sources: Vec<SourceMessage>,
    logical: &[Vec<u8>],
    wire_raw: &[(usize, &RawValue)],
) -> Result<Admissions, Stop> {
    let actor = held.actor();
    let mut newly_admitted = std::collections::HashSet::new();
    let known = sources.len();
    let next = actor.next_ordinal().map_err(ledger_error)?;
    if next != known as u64 {
        return Err(fence("step ledger ordinals are not contiguous"));
    }
    for (index, bytes) in logical.iter().enumerate().skip(known) {
        let provenance = wire_raw
            .iter()
            .find(|(logical_index, _)| *logical_index == index)
            .map(|(_, raw)| raw.get().as_bytes().to_vec())
            .unwrap_or_else(|| bytes.clone());
        let admission = actor
            .admit(SourceMessage::native(
                index as u64,
                bytes.clone(),
                provenance,
            ))
            .map_err(ledger_error)?;
        if admission.newly_admitted {
            newly_admitted.insert(admission.source.mid.clone());
        }
        sources.push(admission.source);
    }
    Ok(Admissions {
        sources,
        newly_admitted,
    })
}

// Setup, hooks and step inherit only source messages kept byte-for-byte when the
// lineage forked, not everything covered by a compaction. Convert the saved parent
// lineage and last retained ordinal in one place so all three declare the same history.
fn provider_descent(
    context: &thalamus_core::mid::provider_context::ProviderContext,
) -> Option<compaction::status::DescendsFrom> {
    context.descends_from.as_ref().map(|parent| {
        compaction::status::DescendsFrom::new(&parent.lineage_id, parent.through_ordinal)
    })
}

/// The declared and set-up role client for a lineage, created on first use.
async fn client_for(
    lane: &LaneInner,
    held: &HeldActor,
    project: &str,
    model: &str,
    sources: &[SourceMessage],
) -> Result<Arc<tokio::sync::Mutex<StepClient>>, Stop> {
    let lineage = held.actor().lineage_id();
    if let Some(client) = lane
        .clients
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&lineage)
    {
        return Ok(Arc::clone(client));
    }
    let context = lane
        .provider_contexts
        .load(&lineage)
        .map_err(|error| unavailable(format!("provider context: {error}")))?
        .ok_or_else(|| fence("provider conversation context missing"))?;
    let mut client = StepClient::new(
        Arc::clone(&lane.transport),
        lane.module_id.clone(),
        project.to_string(),
        context.session.clone(),
    );
    let mut params = Map::new();
    params.insert("serializer_profile".into(), SERIALIZER_PROFILE.into());
    params.insert("observation".into(), "answer".into());
    client
        .declare(
            transform::subscription::DeclareRequest::new(params)
                .with_composition(magic_context_composition(&lane.module_id))
                .with_claude_code(lane.expected_bundle.clone()),
            context.session.clone(),
            lane.budgets.attach,
        )
        .await
        .map_err(|failure| role_stop("attach", failure))?;
    let plan = client.plan()?.clone();
    let mut request = compaction::setup::SetupRequest::new(
        &context.session,
        HARNESS_CLAUDE_CODE,
        request_id(&format!("{lineage}-setup")),
        plan.composition.clone(),
        model,
        now_ms(),
    );
    request.preset = plan.preset.clone();
    request.params = plan.params.clone();
    request.claude_code = Some(plan.bundle.clone());
    request.lineage_id = Some(lineage.clone());
    if plan.setup_descends_from {
        request.descends_from = provider_descent(&context);
    }
    request.newest = sources.last().map(|source| compaction::status::MessageRef {
        ordinal: source.ordinal,
        mid: source.mid.clone(),
    });
    let setup = client
        .setup(request, sources, lane.budgets.attach)
        .await
        .map_err(|failure| role_stop("setup", failure))?;
    tracing::info!(
        target: "transform",
        lineage = %lineage,
        answer_bytes = setup.wire.len(),
        "step lane attached a lineage"
    );
    let compaction::setup::SetupAnswer::Ready { initial, .. } = &setup.answer else {
        return Err(fence("setup did not answer ready"));
    };
    let initial_view = AppliedView {
        compaction_id: initial.compaction_id.clone(),
        version: setup.view.view.version,
        view_id: setup.view.view.view_id.clone(),
        byte_length: setup.view.view.byte_length,
        sha256: setup.view.view.sha256.clone(),
        range_from: setup.view.range.from,
        range_to: setup.view.range.to,
        bytes: setup.view.bytes.clone(),
    };
    // Record setup's initial view before any provider send: the first render serves it,
    // and a send must never rest on a view the ledger does not hold. A lineage that
    // already applied a newer view keeps it; setup never moves a lineage backwards.
    held.actor()
        .update_lane(|state| {
            if state.applied.is_none() {
                state.applied = Some(initial_view);
            }
            Ok(())
        })
        .map_err(ledger_error)?;
    let client = Arc::new(tokio::sync::Mutex::new(client));
    lane.clients
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(lineage, Arc::clone(&client));
    Ok(client)
}

/// Call each declared hook once per newly admitted subject and freeze the whole
/// message's answer before anything is published. A message whose answer is already
/// frozen is never asked again: its frozen bytes are what every later render replays.
async fn run_hooks(
    lane: &LaneInner,
    held: &HeldActor,
    client: &StepClient,
    sources: &[SourceMessage],
    newly_admitted: &std::collections::HashSet<String>,
) -> Result<(), Stop> {
    let _profile = super::profile::phase(super::profile::HOOKS);
    let actor = held.actor();
    let context = lane
        .provider_contexts
        .load(&actor.lineage_id())
        .map_err(|error| unavailable(format!("provider context: {error}")))?
        .ok_or_else(|| fence("provider conversation context missing"))?;
    let descent = provider_descent(&context).map(|parent| {
        transform::hook::DescendsFrom::new(parent.lineage_id, parent.through_ordinal)
    });
    let lane_state = actor.lane().map_err(ledger_error)?;
    // One hook pass reports a single committed delivery bound, even if another
    // response finishes while these hooks are being answered.
    let served_through = actor
        .service()
        .map_err(ledger_error)?
        .served_through_ordinal;
    let applied = lane_state
        .applied
        .clone()
        .ok_or_else(|| fence("no applied view"))?;
    let plan = client.plan()?.clone();
    let steps = actor.steps().map_err(ledger_error)?;
    let steps: std::collections::HashMap<_, _> = steps
        .iter()
        .map(|step| (step.fence.source_mid.as_str(), step))
        .collect();
    let tool_names = {
        let mut cache = lane
            .message_cache
            .lock()
            .map_err(|_| unavailable("message cache poisoned"))?;
        super::tool_names::index(sources, &mut cache)
    };
    let fresh_assistant = freshness::candidate(lane, sources, newly_admitted)?;
    // Source order puts post_assistant before its tool results' post_tool hooks
    // (§3 of the step-transform-provider contract). pre_tool acts on what will
    // execute, before execution (§3, §6); this gateway only sees completed calls
    // in the next request, so it cannot mutate, validate or approve them and does
    // not synthesize a retrospective pre_tool call.
    for source in sources.iter().filter(|s| s.ordinal >= applied.range_to) {
        let existing = steps.get(source.mid.as_str()).copied();
        if existing.is_some_and(|step| step.answer.is_some()) {
            continue;
        }
        let parsed = lane
            .message_cache
            .lock()
            .map_err(|_| unavailable("message cache poisoned"))?
            .parse(&source.ingest)
            .map_err(|error| fence(format!("source message: {error}")))?;
        let message = &parsed.value;
        let subjects = render::subjects(message, |id| tool_names.get(id).cloned());
        // Capture tag eligibility before the hook can wait for a completion to finish.
        // Retrying a saved unanswered hook after gateway restart requires current
        // admission and clean-completion evidence again: losing a tag is safer than
        // tagging a reply that is no longer provably fresh.
        let fresh_for_tag = fresh_assistant == Some(source.mid.as_str())
            && freshness::produced_clean(&actor, source.ordinal)?;
        let specs: Vec<_> = if let Some(step) = existing {
            // The saved fence lists the subjects already offered to the provider.
            // Reuse that list after restart: rechecking admission or completion now
            // could drop a subject and make the pending answer impossible to freeze.
            step.fence
                .parts
                .iter()
                .map(|part| {
                    subjects
                        .iter()
                        .find(|spec| &spec.part == part)
                        .cloned()
                        .ok_or_else(|| fence("frozen hook part is missing from source"))
                })
                .collect::<Result<_, _>>()?
        } else {
            subjects
                .into_iter()
                .filter(|spec| subscription_for(&plan, spec).is_some())
                .collect()
        };
        if specs.is_empty() {
            continue;
        }
        let raw = std::str::from_utf8(&source.ingest)
            .map_err(|_| fence("source message is not UTF-8"))?
            .to_string();
        // A fence begun before a restart is resumed unchanged, so Magic Context returns
        // its committed answer instead of allocating tags again.
        let step_fence = match existing {
            Some(step) => step.fence.clone(),
            None => StepFence {
                request_id: format!("{}-hook-{}", actor.lineage_id(), source.ordinal),
                source_mid: source.mid.clone(),
                input_digest: sha256(&source.ingest),
                declaration_generation: plan.bundle.provider_generation.clone(),
                view: applied.generation(),
                parts: specs.iter().map(|spec| spec.part.clone()).collect(),
            },
        };
        actor.begin_step(step_fence.clone()).map_err(ledger_error)?;
        let mut outcomes = Vec::new();
        let mut wires: Vec<Box<RawValue>> = Vec::new();
        let mut unavailable_reason = None;
        let mut applicator_refused = false;
        let mut edits = Vec::new();
        let mut acknowledged = std::collections::HashSet::new();
        for spec in &specs {
            let declared = subscription_for(&plan, spec).expect("filtered above");
            let subject = match spec.hook {
                transform::subscription::Hook::PreUser => transform::hook::Subject::PreUser {
                    blocks: spec.blocks.clone(),
                    mark: None,
                    delivery: None,
                },
                transform::subscription::Hook::PostAssistant => {
                    transform::hook::Subject::PostAssistant {
                        step_id: step_fence.request_id.clone(),
                        blocks: spec.blocks.clone(),
                    }
                }
                _ => {
                    let (tool, call_id, is_error) = spec.tool.clone().unwrap_or_default();
                    transform::hook::Subject::PostTool {
                        step_id: step_fence.request_id.clone(),
                        tool,
                        tool_call_id: call_id,
                        call_key: None,
                        blocks: spec.blocks.clone(),
                        is_error,
                    }
                }
            };
            let mut call =
                transform::hook::HookCall::new(&plan.session, HARNESS_CLAUDE_CODE, subject)
                    .with_lineage(actor.lineage_id())
                    .with_subject_identity(&source.mid, source.ordinal)
                    .with_raw_message(raw.clone())
                    .with_message(message.clone())
                    .with_item(plan.preset.clone(), plan.params.clone());
            // Hooks run before compaction.step: the provider needs the parent lineage
            // and retained ordinal now to recognize inherited tool calls. Repeat those
            // unchanged values on every hook so retries declare the same history.
            call.descends_from = descent.clone();
            call.served_through_ordinal = served_through;
            let pending = actor.lane().map_err(ledger_error)?.unserved_subjects;
            call.unserved_subjects = wire_unserved(&pending);
            if spec.hook == transform::subscription::Hook::PostTool {
                call = call.with_subject_part(spec.part.clone());
            }
            let hook_kind = match spec.hook {
                transform::subscription::Hook::PreUser => "pre_user",
                transform::subscription::Hook::PostAssistant => "post_assistant",
                _ => "post_tool",
            };
            match thalamus_core::decision_log::timing::with_hook_kind(
                hook_kind,
                client.hook(&call, &step_fence, lane.budgets.hook),
            )
            .await
            {
                Ok(result) if result.fence != step_fence => {
                    return Err(fence("hook answer correlated with another fence"));
                }
                Ok(result) => {
                    acknowledged.extend(pending);
                    let ops = match &result.answer {
                        transform::answer::HookAnswer::Ops { ops } => ops.clone(),
                        _ => Vec::new(),
                    };
                    let admission = if spec.hook == transform::subscription::Hook::PostAssistant
                        && !ops.is_empty()
                        && !fresh_for_tag
                    {
                        Err(render::ApplicatorRefusal::NotFresh)
                    } else {
                        render::admission_op(message, spec, &ops)
                    };
                    match admission {
                        Ok(subject_edits) => edits.extend(subject_edits),
                        Err(reason) => {
                            unavailable_reason = Some(reason.reason().to_string());
                            applicator_refused = true;
                            break;
                        }
                    }
                    outcomes.push(SubjectOutcome {
                        part: spec.part.clone(),
                        operations: serde_json::to_vec(&ops)
                            .map_err(|error| fence(format!("encode hook ops: {error}")))?,
                        tags: Vec::new(),
                    });
                    wires.push(
                        RawValue::from_string(String::from_utf8_lossy(&result.wire).into_owned())
                            .map_err(|_| fence("hook answer is not JSON"))?,
                    );
                }
                Err(failure) => {
                    // Crash stand-in: discard a received answer before saving it. The
                    // next request reuses the saved hook parts and request id, as after
                    // a process crash. A normal pass-policy outage freezes Unavailable.
                    #[cfg(feature = "replay-harness")]
                    if matches!(&failure, Failure::Refused { code, .. } if code == "replay_hook_crash")
                    {
                        return Err(Stop(failure_outcome("hook", failure), LastView::Never));
                    }
                    if matches!(&failure, Failure::Refused { code, .. } if code == "late") {
                        lane.deadline_stats.record();
                    }
                    // A terminal refusal always refuses the turn, even when the hook's
                    // `on_unavailable` policy is `pass`; so does a `refuse` policy. Any other
                    // failure freezes the message unavailable and the turn continues.
                    if matches!(failure, Failure::Terminal { .. })
                        || declared.effective_on_unavailable()
                            == transform::subscription::OnUnavailable::Refuse
                    {
                        return Err(Stop(failure_outcome("hook", failure), LastView::Never));
                    }
                    unavailable_reason = Some(format!("{failure:?}"));
                    break;
                }
            }
        }
        // One unavailable subject freezes the whole message unavailable: a partly
        // tagged message would publish operations MC never saw as a unit.
        let answer = match unavailable_reason {
            Some(reason) => FrozenAnswer {
                wire: Vec::new(),
                outcome: MessageOutcome::Unavailable { reason },
            },
            None => FrozenAnswer {
                wire: serde_json::to_vec(&wires)
                    .map_err(|error| fence(format!("encode hook answers: {error}")))?,
                outcome: MessageOutcome::Applied(outcomes),
            },
        };
        let served = if applicator_refused {
            // Keep every subject with untouched served bytes so a later request
            // can report all of them as unserved. Discard any partial edits.
            Some(source.ingest.clone())
        } else if matches!(answer.outcome, MessageOutcome::Applied(_)) && !edits.is_empty() {
            let original =
                RawValue::from_string(raw).map_err(|_| fence("source message is not JSON"))?;
            let served = cc_step_codec::splice_admission_tags(&original, &edits)
                .map_err(|error| fence(format!("admission splice: {error}")))?;
            Some(served.get().as_bytes().to_vec())
        } else {
            None
        };
        let acknowledged: Vec<_> = acknowledged.into_iter().collect();
        actor
            .freeze_step_with_report(&step_fence, answer, served, &acknowledged)
            .map_err(ledger_error)?;
    }
    Ok(())
}

pub(super) fn wire_unserved(
    subjects: &[UnservedSubject],
) -> Option<Vec<transform::subscription::UnservedSubject>> {
    if subjects.is_empty() {
        return None;
    }
    Some(
        subjects
            .iter()
            .map(|subject| {
                let hook = match subject.hook {
                    UnservedHook::PreUser => transform::subscription::Hook::PreUser,
                    UnservedHook::PostAssistant => transform::subscription::Hook::PostAssistant,
                    UnservedHook::PostTool => transform::subscription::Hook::PostTool,
                };
                let mut wire =
                    transform::subscription::UnservedSubject::new(&subject.subject_mid, hook);
                wire.subject_part = subject.subject_part.clone();
                wire
            })
            .collect(),
    )
}

fn subscription_for<'a>(
    plan: &'a crate::step_contract::FrozenPlan,
    spec: &render::SubjectSpec,
) -> Option<&'a transform::subscription::DeclaredSubscription> {
    plan.declaration.subscriptions.iter().find(|declared| {
        declared.hook == spec.hook
            && declared.phase.is_none()
            && match (&declared.tools, &spec.tool) {
                (Some(tools), Some((name, _, _))) => tools.contains(name),
                _ => true,
            }
    })
}

/// Page the status to `compaction.step` until Magic Context has every admitted
/// message, applying a verified view and arming or acknowledging Channel-2 notices.
/// Returns the notice to serve on this turn.
async fn step(
    lane: &LaneInner,
    input: &TransformInput,
    held: &HeldActor,
    client: &mut StepClient,
    key: &str,
    sources: &[SourceMessage],
    lineage_request: Option<&thalamus_core::LineageRequest>,
) -> Result<Option<PendingNotice>, Stop> {
    #[cfg(test)]
    let _phase = super::benchmark::phase(super::benchmark::STATUS);
    let _profile = super::profile::phase(super::profile::STATUS);
    let actor = held.actor();
    let context = lane
        .provider_contexts
        .load(&actor.lineage_id())
        .map_err(|error| unavailable(format!("provider context: {error}")))?
        .ok_or_else(|| fence("provider conversation context missing"))?;
    let plan = client.plan()?.clone();
    let usage = lane.usage_store.latest(key);
    loop {
        let state = actor.lane().map_err(ledger_error)?;
        let state_unserved = state.unserved_subjects.clone();
        let applied = state
            .applied
            .clone()
            .ok_or_else(|| fence("no applied view"))?;
        let estimate = lane
            .usage_store
            .estimate_tokens_for(key, input.body.len() as u64)
            .unwrap_or(input.body.len() as u64 / 4);
        let mut estimate = compaction::status::Estimate::new(estimate);
        if let Some(usage) = usage {
            // Keep the response's input-token count in `previous_input` for local fit
            // checks. `fill` would send it to MC as trusted status, but this gateway has
            // no request-admission, generation, or publication proof for that claim.
            estimate = estimate.with_previous_input(usage.current_total_input_tokens);
        }
        let id = request_id(&format!("{}-step", actor.lineage_id()));
        let mut status = adapters::status_from_sources(
            sources,
            &actor.lineage_id(),
            &plan,
            adapters::StatusInput {
                request_id: &id,
                step_id: &id,
                request_body: &input.body,
                geometry: &input.geometry,
                context_window: None,
                estimate,
                after_ordinal: state.cursor,
                now: now_ms(),
            },
        )?;
        status.descends_from = provider_descent(&context);
        status.served_through_ordinal = actor
            .service()
            .map_err(ledger_error)?
            .served_through_ordinal;
        status.unserved_subjects = wire_unserved(&state.unserved_subjects);
        status.mid_turn = Some(input.mid_turn);
        status.prefix_rebuilding = prefix::rebuilding(
            lineage_request,
            &actor.lineage_id(),
            &status.model,
            status.now as i64,
        );
        status = status.with_last_applied(applied.compaction_id.clone(), applied.version);
        if let Some(not_applied) = state.not_applied.as_ref() {
            status = status.with_not_applied(compaction::status::NotAppliedRef::new(
                not_applied.compaction_id.clone(),
                not_applied.version,
                not_applied.reason.clone(),
            ));
        }
        let reported = match state.notice_ack.as_ref() {
            Some(ack) => {
                let receipt: compaction::notice::DispatchReceipt =
                    serde_json::from_str(&ack.receipt_json)
                        .map_err(|error| fence(format!("stored notice receipt: {error}")))?;
                adapters::Channel2Ack {
                    delivered_id: ack.delivered_id.clone(),
                    receipt,
                }
                .apply(&mut status);
                Some(ack.delivered_id.clone())
            }
            None => None,
        };
        // Template for the compaction hook: the same geometry and usage, but no messages
        // and no notice receipt. A hook status runs after this page drained the messages,
        // and a receipt is reported once, by the wire turn that owns it.
        let messages = std::mem::take(&mut status.messages);
        let mut template = status.clone();
        status.messages = messages;
        template.more = false;
        template.channel2_delivered_id = None;
        template.channel2_receipt = None;
        // Clear prefix_rebuilding: a later hook is not the request whose cache was lost.
        template.prefix_rebuilding = None;
        let template = serde_json::to_string(&template)
            .map_err(|error| fence(format!("encode status template: {error}")))?;
        let page = client.status_page(status)?;
        let fence_state = compaction::fence::FenceState {
            newest_request_id: page.request_id.clone(),
            last_applied_version: page.last_applied.as_ref().map(|view| view.version),
            newest_ordinal: page.newest.as_ref().map(|message| message.ordinal),
            newest_deadline_ms: Some(now_ms().saturating_add(lane.budgets.step.as_millis() as u64)),
        };
        let result = match client
            .step(&page, &fence_state, sources, lane.budgets.step)
            .await
        {
            Ok(result) => result,
            Err(failure) => {
                if matches!(&failure, Failure::Refused { code, .. } if code == "late") {
                    lane.deadline_stats.record();
                }
                return Err(role_stop("compaction.step", failure));
            }
        };
        tracing::debug!(
            target: "transform",
            answer_bytes = result.wire.len(),
            messages = page.messages.len(),
            more = page.more,
            "compaction.step page answered"
        );
        let (directive, candidate) = match &result.answer {
            compaction::answer::StepAnswer::Noop {
                channel2_directive, ..
            } => (channel2_directive.clone(), None),
            compaction::answer::StepAnswer::CompactionMessage {
                compaction,
                channel2_directive,
                ..
            } => {
                let candidate = if let Some(failure) = result.structural.as_ref() {
                    Err(failure.clone())
                } else {
                    let view = result
                        .view
                        .as_ref()
                        .ok_or_else(|| fence("compaction message without a verified view"))?;
                    let candidate = AppliedView {
                        compaction_id: compaction.compaction_id.clone(),
                        version: view.view.version,
                        view_id: view.view.view_id.clone(),
                        byte_length: view.view.byte_length,
                        sha256: view.view.sha256.clone(),
                        range_from: view.range.from,
                        range_to: view.range.to,
                        bytes: view.bytes.clone(),
                    };
                    view_is_servable(&candidate, sources)
                        .map(|()| candidate)
                        .map_err(|reason| Failure::local(&reason))
                };
                (channel2_directive.clone(), Some((compaction, candidate)))
            }
            compaction::answer::StepAnswer::Wait { .. } => (None, None),
            compaction::answer::StepAnswer::Refuse { .. } => {
                return Err(fence("compaction.step refusal passed the role client"))
            }
        };
        actor
            .update_lane(|state| {
                state.acknowledge_unserved(&state_unserved);
                state.cursor = result.cursor.or(state.cursor);
                state.status_template = Some(template.clone());
                if let Some(delivered) = reported.as_ref() {
                    // The receipt reached Magic Context in an answered status.
                    state.notice_ack = None;
                    if state
                        .notice
                        .as_ref()
                        .is_some_and(|notice| &notice.directive_id == delivered)
                    {
                        state.notice = None;
                    }
                }
                if let Some(directive) = directive.as_ref() {
                    if reported.as_deref() != Some(directive.directive_id.as_str()) {
                        state.notice = Some(PendingNotice {
                            directive_id: directive.directive_id.clone(),
                            text: directive.text.clone(),
                            armed_at_ms: directive.armed_at_ms,
                        });
                    }
                }
                match candidate.as_ref() {
                    Some((_, Ok(view))) => {
                        state.applied = Some(view.clone());
                        state.not_applied = None;
                    }
                    Some((compaction, Err(_))) => {
                        state.not_applied = Some(NotAppliedView {
                            compaction_id: compaction.compaction_id.clone(),
                            version: compaction.version,
                            reason: compaction::status::STRUCTURAL.to_string(),
                        });
                    }
                    _ => {}
                }
                Ok(())
            })
            .map_err(ledger_error)?;
        if let Some((_, Err(failure))) = candidate {
            let (reason, detail) = match &failure {
                Failure::Refused { code, message, .. }
                | Failure::Unavailable { code, message }
                | Failure::Terminal { code, message } => (code, message),
            };
            tracing::warn!(target: "transform", "step view not applied: {reason}: {detail}");
            // last_view_or_refuse must reject changes inside the previously covered
            // history before serving the prior applied view plus the raw tail.
            return Err(Stop(
                failure_outcome("compaction.step", failure),
                LastView::Admissible,
            ));
        }
        if !page.more {
            break;
        }
    }
    Ok(actor.lane().map_err(ledger_error)?.notice)
}

/// A view can be served only if its range lies inside admitted history and its head
/// authors no signed reasoning; otherwise it is recorded as not applied.
fn view_is_servable(view: &AppliedView, sources: &[SourceMessage]) -> Result<(), String> {
    if view.range_from > view.range_to || view.range_to > sources.len() as u64 {
        return Err("view range outside admitted history".into());
    }
    let head = view_messages(view)?;
    cc_step_codec::render(
        &head,
        &[],
        cc_step_codec::CacheRequest {
            envelope_markers: 0,
            authored_policy: None,
            requested_ttl: None,
            extended_ttl_offered: false,
        },
    )
    .map(|_| ())
    .map_err(|error| error.to_string())
}

fn view_messages(view: &AppliedView) -> Result<Vec<IngestMessage>, String> {
    let messages: Vec<Box<RawValue>> =
        serde_json::from_str(&view.bytes).map_err(|error| error.to_string())?;
    messages
        .iter()
        .map(|message| IngestMessage::from_raw(message).map_err(|error| error.to_string()))
        .collect()
}

fn verify_served(
    source: &SourceMessage,
    served: &ServedMessage,
    cache: &mut super::message_cache::MessageCache,
) -> Result<super::VerifiedServed, Stop> {
    Ok(super::VerifiedServed {
        bytes: Arc::from(verify_served_raw(source, served, cache)?),
        digest: served.digest.clone(),
        last_used: 0,
    })
}

fn verify_served_raw(
    source: &SourceMessage,
    served: &ServedMessage,
    cache: &mut super::message_cache::MessageCache,
) -> Result<Box<RawValue>, Stop> {
    if served.digest != ServedMessage::digest_for(&source.mid, served.bytes.as_bytes()) {
        return Err(fence("served message digest mismatch"));
    }
    let raw = RawValue::from_string(served.bytes.clone())
        .map_err(|_| fence("served message is not JSON"))?;
    let value: Value =
        serde_json::from_str(raw.get()).map_err(|_| fence("served message is not JSON"))?;
    let original = cache
        .parse(&source.ingest)
        .map_err(|_| fence("source is not JSON"))?;
    if !value.is_object() || value["role"] != original.value["role"] {
        return Err(fence("served message role mismatch"));
    }
    Ok(raw)
}

/// New-format records replay the exact committed wire message, including its scalar
/// or block wrapper, even for Unavailable outcomes. Without committed bytes, use the
/// request's equivalent wrapper; only old-format records may apply edits to it.
/// Rendering never changes the original source message ID.
fn render_source<'a>(
    source: &'a SourceMessage,
    record: Option<&StepRecord>,
    tool_names: &std::collections::HashMap<String, String>,
    current: Option<&'a RawValue>,
    cache: &mut super::message_cache::MessageCache,
    verified: &'a mut super::VerifiedServedCache,
) -> Result<std::borrow::Cow<'a, RawValue>, Stop> {
    if let Some(record) = record.filter(|record| record.format == 2) {
        if let Some(served) = &record.served {
            if served.bytes.len() > verified.max_bytes {
                return verify_served_raw(source, served, cache).map(std::borrow::Cow::Owned);
            }
            let cached = verified.get(&source.mid);
            if cached.is_some_and(|cached| cached.bytes.get() == served.bytes) {
                if cached.unwrap().digest != served.digest {
                    return Err(fence("served message digest mismatch"));
                }
            } else {
                verified.insert(source.mid.clone(), verify_served(source, served, cache)?);
            }
            // Always replay the verified buffer, never the freshly loaded store copy.
            return Ok(std::borrow::Cow::Borrowed(&verified[&source.mid].bytes));
        }
        if let Some(FrozenAnswer {
            outcome: MessageOutcome::Applied(subjects),
            ..
        }) = &record.answer
        {
            for subject in subjects {
                let ops: Vec<transform::answer::Operation> =
                    serde_json::from_slice(&subject.operations)
                        .map_err(|_| fence("invalid frozen operations"))?;
                if !ops.is_empty() {
                    return Err(fence("served message missing for applied operations"));
                }
            }
        }
    }
    let raw: &RawValue = match current {
        Some(raw) if super::source::same_source(&source.ingest, raw.get().as_bytes()) => raw,
        _ => serde_json::from_slice(&source.ingest).map_err(|_| fence("source is not JSON"))?,
    };
    let Some(FrozenAnswer {
        outcome: MessageOutcome::Applied(subjects),
        ..
    }) = record.and_then(|record| record.answer.as_ref())
    else {
        return Ok(std::borrow::Cow::Borrowed(raw));
    };
    let message = cache
        .parse(raw.get().as_bytes())
        .map_err(|_| fence("source is not JSON"))?;
    let specs = render::subjects(&message.value, |id| tool_names.get(id).cloned());
    let mut current = std::borrow::Cow::Borrowed(raw);
    for subject in subjects {
        let spec = specs
            .iter()
            .find(|spec| spec.part == subject.part)
            .ok_or_else(|| fence("frozen subject no longer in its message"))?;
        let ops: Vec<transform::answer::Operation> = serde_json::from_slice(&subject.operations)
            .map_err(|error| fence(format!("frozen operations: {error}")))?;
        if !ops.is_empty() {
            current = std::borrow::Cow::Owned(
                render::apply_ops(&current, spec, &ops)
                    .map_err(|error| fence(format!("apply frozen operations: {error}")))?,
            );
        }
    }
    Ok(current)
}

/// Assemble the view head and the surviving tail, plan cache markers on that copy, and
/// splice the result into the request's own envelope. Returns the body and the source
/// ids whose frozen answers it published.
#[allow(clippy::too_many_arguments)]
fn render_turn(
    lane: &LaneInner,
    input: &TransformInput,
    held: &HeldActor,
    state: &LaneState,
    sources: &[SourceMessage],
    carried: usize,
    extra: &[Vec<u8>],
    native: Option<(u64, &[IngestMessage])>,
) -> Result<(Vec<u8>, Vec<String>), Stop> {
    #[cfg(test)]
    let _phase = super::benchmark::phase(super::benchmark::RENDER);
    let _profile = super::profile::phase(super::profile::RENDER);
    let applied = state
        .applied
        .as_ref()
        .ok_or_else(|| fence("no applied view"))?;
    view_is_servable(applied, sources).map_err(|error| fence(format!("applied view: {error}")))?;
    let head = view_messages(applied).map_err(|error| fence(format!("applied view: {error}")))?;
    let steps = held.actor().steps().map_err(ledger_error)?;
    let steps: std::collections::HashMap<_, _> = steps
        .iter()
        .map(|step| (step.fence.source_mid.as_str(), step))
        .collect();
    let mut tail = Vec::new();
    let mut served = Vec::new();
    let mut cache = lane
        .message_cache
        .lock()
        .map_err(|_| unavailable("message cache poisoned"))?;
    let mut verified = lane
        .verified_served
        .lock()
        .map_err(|_| unavailable("served verification cache poisoned"))?;
    let tool_names = super::tool_names::index(sources, &mut cache);
    if applied.range_to as usize > carried {
        return Err(fence(
            "the applied view covers messages this request does not carry",
        ));
    }
    for source in &sources[applied.range_to as usize..carried] {
        let frozen = steps.get(source.mid.as_str()).copied();
        if frozen.is_some_and(|step| step.answer.is_some()) {
            served.push(source.mid.clone());
        }
        let native_message = native.and_then(|(first, messages)| {
            source
                .ordinal
                .checked_sub(first)
                .and_then(|index| messages.get(index as usize))
        });
        let rendered = render_source(
            source,
            frozen,
            &tool_names,
            native_message.map(IngestMessage::raw),
            &mut cache,
            &mut verified,
        )?;
        let original = native_message.filter(|message| message.raw().get() == rendered.get());
        // This request's native message already passed codec validation. Reuse it
        // only if frozen hook replay left its bytes unchanged; changed hook output
        // still goes through normalization and validation.
        tail.push(match original {
            Some(message) => message.clone(),
            None => cache
                .ingest(&rendered)
                .map_err(|error| fence(format!("rendered source: {error}")))?,
        });
    }
    // Messages served but never admitted (a side request's swapped last message) go out
    // as they arrived, without hook operations.
    for raw in extra {
        let raw = RawValue::from_string(
            String::from_utf8(raw.clone()).map_err(|_| fence("message is not UTF-8"))?,
        )
        .map_err(|_| fence("message is not JSON"))?;
        tail.push(
            IngestMessage::from_raw(&raw).map_err(|error| fence(format!("message: {error}")))?,
        );
    }
    let (preserved, authored) = thalamus_core::preserved_markers_and_message_policy(&input.body)
        .map_err(|error| fence(format!("cache markers: {error}")))?;
    // The proxy consolidates the harness's system markers onto one block before sending,
    // so the budget counts the system side as it will be sent.
    let envelope_markers = thalamus_core::consolidated_system_marker_count(&input.body)
        .unwrap_or(preserved)
        .min(preserved);
    let rendered = cc_step_codec::render(
        &head,
        &tail,
        cc_step_codec::CacheRequest {
            envelope_markers,
            authored_policy: authored.as_ref(),
            requested_ttl: None,
            extended_ttl_offered: input.extended_cache_ttl_offered,
        },
    )
    .map_err(|error| fence(format!("render: {error}")))?;
    lane.ttl_stats.record(rendered.ttl_decision);
    tracing::debug!(
        target: "transform",
        anchors = rendered.anchors.len(),
        head = head.len(),
        "step render planned cache anchors"
    );
    let bytes = thalamus_core::replace_messages_array(&input.body, &rendered.messages)
        .map_err(|error| fence(format!("replace messages array: {error}")))?;
    let bytes = match thalamus_core::consolidate_system_anchor(&bytes) {
        thalamus_core::AppendOutcome::Appended(consolidated) => consolidated,
        thalamus_core::AppendOutcome::Skipped => bytes,
    };
    #[cfg(test)]
    let _phase = super::benchmark::phase(super::benchmark::OUTBOUND);
    let _profile = super::profile::phase(super::profile::OUTBOUND);
    thalamus_core::validate_anthropic_outbound(&bytes)
        .map_err(|error| fence(format!("outbound gate: {error}")))?;
    Ok((bytes, served))
}

#[cfg(test)]
mod served_cache_tests {
    use super::*;
    use crate::cc_step_lane::{message_cache::MessageCache, VerifiedServedCache};
    use std::collections::HashMap;

    fn fixture(ordinal: u64) -> (SourceMessage, StepRecord) {
        let source = SourceMessage::native(
            ordinal,
            br#"{"role":"user","content":"literal \u00e9"}"#.to_vec(),
            Vec::new(),
        );
        let served = ServedMessage::new(
            &source.mid,
            format!(r#"{{"role":"user","content":"§{ordinal}§ literal \u00e9"}}"#),
        );
        let record = StepRecord {
            format: 2,
            fence: StepFence {
                request_id: "hook".into(),
                source_mid: source.mid.clone(),
                input_digest: sha256(&source.ingest),
                declaration_generation: "generation".into(),
                view: thalamus_core::mid::cc_step_state::ViewGeneration {
                    compaction_id: "view".into(),
                    version: 0,
                },
                parts: vec!["message".into()],
            },
            answer: Some(FrozenAnswer {
                wire: Vec::new(),
                outcome: MessageOutcome::Applied(vec![SubjectOutcome {
                    part: "message".into(),
                    operations: b"not JSON".to_vec(),
                    tags: Vec::new(),
                }]),
            }),
            served: Some(served),
            reported: false,
        };
        (source, record)
    }

    fn replay(
        source: &SourceMessage,
        record: &StepRecord,
        parsed: &mut MessageCache,
        verified: &mut VerifiedServedCache,
    ) -> String {
        match render_source(
            source,
            Some(record),
            &HashMap::new(),
            None,
            parsed,
            verified,
        ) {
            Ok(raw) => raw.get().to_owned(),
            Err(_) => panic!("valid served bytes must replay"),
        }
    }

    #[test]
    fn verified_served_lru_bounds_bytes_and_reverifies_evicted_mid() {
        let messages: Vec<_> = (0..4).map(fixture).collect();
        let size = messages[0].1.served.as_ref().unwrap().bytes.len();
        let mut parsed = MessageCache::default();
        // Scale the budget down to test eviction without allocating hundreds of MiB.
        let mut verified = VerifiedServedCache {
            max_bytes: size * 2,
            ..Default::default()
        };
        for (source, record) in &messages[..2] {
            assert_eq!(
                replay(source, record, &mut parsed, &mut verified),
                record.served.as_ref().unwrap().bytes
            );
        }
        let evicted_buffer = verified[&messages[1].0.mid].bytes.clone();
        replay(&messages[0].0, &messages[0].1, &mut parsed, &mut verified);
        replay(&messages[2].0, &messages[2].1, &mut parsed, &mut verified);
        assert_eq!(verified.entries.len(), 2);
        assert_eq!(verified.bytes, size * 2);
        assert!(
            verified.contains_key(&messages[0].0.mid),
            "recent hit must survive eviction"
        );
        assert!(
            !verified.contains_key(&messages[1].0.mid),
            "least recently used MID must be evicted"
        );
        replay(&messages[3].0, &messages[3].1, &mut parsed, &mut verified);
        assert!(!verified.contains_key(&messages[0].0.mid));
        assert!(verified.contains_key(&messages[2].0.mid));
        assert!(verified.contains_key(&messages[3].0.mid));

        let (source, original) = &messages[1];
        let mut corrupt = original.clone();
        corrupt.served.as_mut().unwrap().digest = "wrong".into();
        assert!(render_source(
            source,
            Some(&corrupt),
            &HashMap::new(),
            None,
            &mut parsed,
            &mut verified
        )
        .is_err());
        assert!(
            !verified.contains_key(&source.mid),
            "failed cold verification cannot populate the cache"
        );
        assert_eq!(
            replay(source, original, &mut parsed, &mut verified),
            original.served.as_ref().unwrap().bytes
        );
        assert!(
            !Arc::ptr_eq(&evicted_buffer, &verified[&source.mid].bytes),
            "evicted MID must be verified into a fresh buffer"
        );
        assert!(verified.bytes <= verified.max_bytes);
        assert_eq!(
            verified.bytes,
            verified
                .entries
                .values()
                .map(|entry| entry.bytes.get().len())
                .sum::<usize>()
        );
        assert_eq!(verified.recency.len(), verified.entries.len());
    }

    #[test]
    fn oversized_served_message_replays_without_caching() {
        assert_eq!(VerifiedServedCache::default().max_bytes, 256 * 1024 * 1024);
        let (source, record) = fixture(0);
        let served = record.served.as_ref().unwrap();
        let mut parsed = MessageCache::default();
        let mut verified = VerifiedServedCache {
            max_bytes: served.bytes.len() - 1,
            ..Default::default()
        };
        for _ in 0..2 {
            let rendered = render_source(
                &source,
                Some(&record),
                &HashMap::new(),
                None,
                &mut parsed,
                &mut verified,
            )
            .unwrap_or_else(|_| panic!("oversized served bytes must replay"));
            assert_eq!(rendered.get(), served.bytes);
            assert!(matches!(rendered, std::borrow::Cow::Owned(_)));
            assert!(verified.entries.is_empty());
            assert!(verified.recency.is_empty());
            assert_eq!(verified.bytes, 0);
        }
        let mut corrupt = record.clone();
        corrupt.served.as_mut().unwrap().digest = "wrong".into();
        assert!(render_source(
            &source,
            Some(&corrupt),
            &HashMap::new(),
            None,
            &mut parsed,
            &mut verified
        )
        .is_err());
        assert!(verified.entries.is_empty());
        assert_eq!(verified.bytes, 0);
    }
}

#[cfg(test)]
mod layout_tests {
    use super::*;

    #[test]
    fn codec_provenance_and_gateway_ids_survive_cut() {
        let raw = br#"{"messages":[{"role":"user","content":"head"},{"role":"assistant","content":[{ "type":"thinking", "thinking":"secret", "signature":"signed\\u0041" },{"type":"text","text":"tail","cache_control":{"type":"ephemeral"}}]}]}"#;
        let native = cc_step_codec::ingest_request(raw).unwrap();
        let mut sources: Vec<_> = (0..27)
            .map(|ordinal| {
                SourceMessage::native(
                    ordinal,
                    br#"{"role":"user","content":"history"}"#.to_vec(),
                    Vec::new(),
                )
            })
            .collect();
        let source = SourceMessage {
            mid: "ccs-stable".into(),
            ordinal: 27,
            ingest: native[1].raw().get().as_bytes().to_vec(),
            provenance: Vec::new(),
        };
        sources.push(source.clone());
        let mut logical: Vec<_> = sources[..27]
            .iter()
            .map(|source| source.ingest.clone())
            .collect();
        logical.push(native[1].raw().get().as_bytes().to_vec());
        assert!(prove_layout(2, 1, 27, &sources, &logical).is_ok());
        assert_eq!(sources[27].mid, "ccs-stable");
        assert_eq!(sources[27].ordinal, 27);
        assert_eq!(sources[27].ingest, source.ingest);
        assert_eq!(native[0].raw().get(), r#"{"role":"user","content":"head"}"#);
        let spelling = std::str::from_utf8(&sources[27].ingest).unwrap();
        assert!(spelling.contains(
            r#"{ "type":"thinking", "thinking":"secret", "signature":"signed\\u0041" }"#
        ));
        assert!(!spelling.contains("cache_control"));
    }

    #[test]
    fn changed_or_missing_pins_decline() {
        let body = br#"{"messages":[{"role":"user","content":"new"}]}"#;
        let logical: Vec<_> = cc_step_codec::ingest_request(body)
            .unwrap()
            .into_iter()
            .map(|message| message.raw().get().as_bytes().to_vec())
            .collect();
        let pin = SourceMessage::native(
            0,
            br#"{"role":"user","content":"old"}"#.to_vec(),
            Vec::new(),
        );
        assert!(prove_layout(1, 0, 0, &[pin], &logical).is_err());
        assert!(prove_layout(1, 0, 0, &[], &logical).is_err());
        assert!(prove_layout(1, 2, 0, &[], &[]).is_err());
        assert!(prove_layout(1, 0, 1, &[], &[]).is_err());
    }
}
