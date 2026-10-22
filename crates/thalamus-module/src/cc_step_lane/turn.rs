//! Admission, asynchronous view application and fail-closed request publication.
use super::{now_ms, refusal, LaneInner, RuntimeSession, HARNESS_CLAUDE_CODE};
use crate::{
    async_compaction::{
        self, admission,
        contract::{self, ride::RideCause},
        model, Binding,
    },
    cc_step_codec,
};
use serde_json::{value::RawValue, Value};
use sha2::{Digest, Sha256};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use thalamus_core::{
    hook_cut::InstalledView,
    mid::cc_step_state::{HeldActor, SourceMessage},
    AtomicCommandBind, BoundCommand, MessageFps, TransformInput, TransformOutcome, TransformResult,
    TransformSurfaceState,
};
use thalamus_runner_core::compaction::{Boundary, NoticeInput, Plan};
#[path = "completion.rs"]
pub(super) mod completion;
#[path = "prefix.rs"]
pub(super) mod prefix;
static NEXT_REQUEST: AtomicU64 = AtomicU64::new(0);
pub(super) fn request_id(prefix: &str) -> String {
    format!(
        "{prefix}-{}-{}",
        now_ms(),
        NEXT_REQUEST.fetch_add(1, Ordering::Relaxed)
    )
}
pub(super) struct Stop(pub(super) TransformOutcome);
fn fence(reason: impl Into<String>) -> Stop {
    Stop(TransformOutcome::RawOnlyFence(reason.into()))
}
fn unavailable(reason: impl Into<String>) -> Stop {
    Stop(TransformOutcome::Unavailable(reason.into()))
}
/// The context ceiling's refusal. It is the retryable 503: each of Claude Code's
/// retries waits at the ceiling again, which gives Magic Context time to deliver a
/// view. The gateway serves no runs, so it reports the ceiling on the refused request
/// itself: the message names the cause, the request's estimated size and the window,
/// in tokens, and Claude Code shows it once its retries run out.
fn ceiling(cause: &str, size: u64, window: u64) -> Stop {
    Stop(TransformOutcome::UnavailableWithMessage(format!(
        "context_ceiling: This conversation reached its context ceiling, so this turn was not sent (cause: {cause}, size: {size} tokens, window: {window} tokens)."
    )))
}
/// Setup refusals Magic Context sends that this contract version does not name, and
/// that retrying cannot change: the conversation's state from Magic Context's earlier
/// full-array route cannot be read, or matches more than one key. Matched by exact
/// name; every other unknown code stays retryable.
const TERMINAL_UNNAMED_SETUP_REFUSALS: &[&str] =
    &["full_array_state_unreadable", "full_array_key_ambiguous"];
fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
impl From<async_compaction::Error> for Stop {
    fn from(error: async_compaction::Error) -> Self {
        unavailable(error.to_string())
    }
}
impl From<async_compaction::SetupFailure> for Stop {
    fn from(error: async_compaction::SetupFailure) -> Self {
        // Only these explicit role codes are terminal at the HTTP boundary. Other
        // refusals, including future codes, retain the 503 path.
        use contract::errors::RefuseCode;
        match error.code.as_ref() {
            Some(code) if code.is_setup_identity_mismatch() => {
                Stop(TransformOutcome::PeerRefused {
                    code: "setup_identity_mismatch".into(),
                    message:
                        "setup_identity_mismatch: The session's route does not match its Setup."
                            .into(),
                })
            }
            // Claude Code has no standalone Magic Context to hand the session back to,
            // and a runner that cannot take the provider's checkpoint cannot number the
            // session, so both end the request by name; retrying cannot change them.
            Some(
                code @ (RefuseCode::StandaloneSessionNotMigrated
                | RefuseCode::TagCheckpointUnsupported),
            ) => Stop(TransformOutcome::PeerRefused {
                code: code.as_str().into(),
                message: error.to_string(),
            }),
            Some(code @ RefuseCode::Unknown(name))
                if TERMINAL_UNNAMED_SETUP_REFUSALS.contains(&name.as_str()) =>
            {
                Stop(TransformOutcome::PeerRefused {
                    code: code.as_str().into(),
                    message: error.to_string(),
                })
            }
            _ => unavailable(error.to_string()),
        }
    }
}
struct Prepared<'a> {
    held: HeldActor,
    logical: Vec<Vec<u8>>,
    key: String,
    isolated: bool,
    bound: Option<BoundCommand>,
    snapshot_prefix: Vec<Vec<u8>>,
    first_ordinal: u64,
    /// The original request bytes of each logical message the wire carried, keyed by
    /// logical index, for provenance.
    wire_raw: Vec<(usize, &'a RawValue)>,
    installed: Option<InstalledView>,
    known: Vec<SourceMessage>,
}

/// Ingest, recognise an installed hook head, and classify the lineage.
async fn prepare<'a>(
    lane: &LaneInner,
    runtime: &RuntimeSession,
    input: &'a TransformInput,
    project: &str,
    pre_key: &str,
) -> Result<Prepared<'a>, Stop> {
    let _profile = super::profile::phase(super::profile::INGEST);
    let original = cc_step_codec::request_messages(&input.body)
        .map_err(|error| fence(format!("native decode: {error}")))?;
    let ingested = {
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
    let (installed, known) = {
        let _profile = super::profile::phase(super::profile::LEDGER);
        lane.journal
            .recognize(&held.actor(), &observed)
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
        if thalamus_core::mid::cc_step_state::same_source(&source.ingest, bytes) {
            bytes.clone_from(&source.ingest);
        }
    }
    let matched = known
        .iter()
        .zip(&logical)
        .take_while(|(source, bytes)| source.ingest == **bytes)
        .count();
    let isolated = (known.len() >= 2 && logical.len() == known.len() && matched + 1 == known.len())
        || (matched == logical.len() && matched < known.len());
    if isolated {
        return Ok(Prepared {
            held,
            logical,
            key: pre_key.into(),
            isolated: true,
            bound: None,
            snapshot_prefix,
            first_ordinal,
            wire_raw,
            installed,
            known,
        });
    }
    completion::reconcile_before_admission(&held.actor()).map_err(ledger_error)?;
    if installed.is_some() {
        lane.journal
            .recover(
                &held.actor(),
                &ingested
                    .iter()
                    .map(|m| m.raw().get().as_bytes().to_vec())
                    .collect::<Vec<_>>(),
            )
            .map_err(unavailable)?;
    }
    resolve_marker(
        runtime,
        installed
            .as_ref()
            .map(|view| (view.view.version, view.range.to)),
    )?;
    if runtime.session.has_pending_marker()? && !known.is_empty() {
        advance(
            lane,
            runtime,
            input,
            &known,
            &held.actor().lineage_id(),
            size(lane, pre_key, &input.body),
            None,
        )?;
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
    let command = atomic_command_bind(input, project, now);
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
    Ok(Prepared {
        held,
        logical,
        key: resolved.conversation_key,
        isolated: false,
        bound,
        snapshot_prefix,
        first_ordinal,
        wire_raw,
        installed,
        known,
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
    let descent = lane.descent.lock().unwrap_or_else(|e| e.into_inner());
    let Some((observations, edges)) = descent.as_ref() else {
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

fn atomic_command_bind<'a>(
    input: &'a TransformInput,
    project_root: &'a str,
    now_ms: i64,
) -> Option<AtomicCommandBind<'a>> {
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

struct Clock(tokio::time::Instant);
impl thalamus_runner_core::compaction::rides::Clock for Clock {
    fn now_ms(&self) -> u64 {
        self.0.elapsed().as_millis() as u64
    }
    async fn sleep_until(&self, deadline: u64) {
        tokio::time::sleep_until(self.0 + std::time::Duration::from_millis(deadline)).await
    }
}

pub(super) async fn apply(lane: &LaneInner, input: &TransformInput) -> TransformResult {
    let now = now_ms();
    let observed = input
        .request_stamp
        .as_ref()
        .map_or(now, |s| s.request_observed_at_ms);
    let budget = async_compaction::deadline::RequestBudget::observed_at_ms(observed, now);
    let Some(wait) = budget.remaining_ms() else {
        return refusal(
            TransformOutcome::Unavailable("request first-byte deadline exhausted".into()),
            None,
            None,
        );
    };
    let future = super::profile::measure(
        input.wire_message_count,
        input.body.len(),
        apply_inner(lane, input, &budget),
    );
    match tokio::time::timeout(std::time::Duration::from_millis(wait), future).await {
        Ok(result) => result,
        Err(_) => {
            lane.deadline_stats.record();
            refusal(
                TransformOutcome::Unavailable("compaction_unavailable: request deadline".into()),
                None,
                None,
            )
        }
    }
}
async fn apply_inner(
    lane: &LaneInner,
    input: &TransformInput,
    budget: &async_compaction::deadline::RequestBudget,
) -> TransformResult {
    thalamus_core::decision_log::timing::activate();
    // The proxy has already resolved ProjectScope under its bounded canonicalizer.
    // Reopening the filesystem here would change that identity and its refusal rules.
    let Some(project) = input.project_root.as_deref() else {
        return refusal(
            TransformOutcome::RawOnlyFence("project scope missing".into()),
            None,
            None,
        );
    };
    // Before the lineage lookup below, which can create the session's step head.
    if let Err(Stop(outcome)) = refuse_fork(
        lane,
        input,
        &crate::runner_read::session_ref(project, &input.session_id, input.agent_id.as_deref()),
    ) {
        return refusal(outcome, None, None);
    }
    let pre_key = match lane
        .mids
        .current_conversation_key(&input.session_id, input.agent_id.as_deref())
    {
        Ok(key) => key,
        Err(error) => {
            return refusal(
                TransformOutcome::Unavailable(format!("lineage store: {error:?}")),
                None,
                None,
            )
        }
    };
    let scope = match lane.ledger.current_scope(project, &pre_key) {
        Ok(scope) => scope,
        Err(error) => {
            return refusal(
                TransformOutcome::Unavailable(error.to_string()),
                Some(pre_key),
                None,
            )
        }
    };
    let native_session = admission::session_string(&input.session_id, input.agent_id.as_deref());
    let reference =
        crate::runner_read::session_ref(project, &input.session_id, input.agent_id.as_deref());
    let runtime = match lane.runtime(
        &reference,
        Binding {
            project: project.into(),
            session: native_session,
            session_id: input.session_id.clone(),
            agent_id: input.agent_id.clone(),
            provider: lane.module_id.clone(),
            scope,
        },
    ) {
        Ok(runtime) => runtime,
        Err(error) => return refusal(TransformOutcome::Unavailable(error), Some(pre_key), None),
    };
    let gate = runtime.turn.clone().lock_owned().await;
    if let Err(error) = recover_state_loss(lane, &runtime).await {
        return refusal(TransformOutcome::Unavailable(error), Some(pre_key), None);
    }
    let mut prepared = match prepare(lane, &runtime, input, project, &pre_key).await {
        Ok(prepared) => prepared,
        Err(Stop(outcome)) => return refusal(outcome, Some(pre_key), None),
    };
    let key = prepared.key.clone();
    let isolated = prepared.isolated;
    let bound = prepared.bound.take();
    let lineage_request = if isolated {
        None
    } else {
        input.request_stamp.as_ref().and_then(|stamp| {
            lane.commands.response_observations.begin_request(
                &key,
                stamp.request_sequence,
                now_ms() as i64,
            )
        })
    };
    let mut result = match run(
        lane,
        input,
        project,
        prepared,
        &runtime,
        gate,
        budget,
        lineage_request.as_ref(),
    )
    .await
    {
        Ok(result) => result,
        Err(Stop(outcome)) => refusal(outcome, Some(key.clone()), Some(key.clone())),
    };
    if let Some(request) = lineage_request.as_ref() {
        if let Ok(scope) = lane.ledger.current_scope(project, &key) {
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

/// Refuse a new Claude Code session that carries a managed conversation's history,
/// such as a fork or a resume into a new session id, before anything of it is
/// written: no binding, message id, admission, Setup or upstream request.
///
/// Only a conversation the gateway has not bound yet is checked, so a conversation
/// already being served, its retries and its in-flight requests are never refused.
/// A brand-new session's first request carries no model reply and is never a fork. A
/// request that does carry replies is a fork when another session's managed
/// conversation admitted every one of them byte for byte; a session resumed from
/// before the gateway managed it is admitted as new unless one managed conversation
/// holds every reply it carries.
fn refuse_fork(lane: &LaneInner, input: &TransformInput, reference: &str) -> Result<(), Stop> {
    let known = lane
        .sessions
        .lock()
        .map_err(|_| unavailable("session registry poisoned"))?
        .contains_key(reference);
    if known || async_compaction::Session::is_bound(&lane.mids.shared_store(), reference)? {
        return Ok(());
    }
    // A request that does not decode is refused by the admission that follows, with
    // its own reason; only a decodable request can be recognised as a fork.
    let Ok(messages) = cc_step_codec::request_messages(&input.body) else {
        return Ok(());
    };
    let mut replies = Vec::new();
    {
        let mut cache = lane
            .message_cache
            .lock()
            .map_err(|_| unavailable("message cache poisoned"))?;
        for raw in messages {
            #[derive(serde::Deserialize)]
            struct Role<'a> {
                #[serde(borrow)]
                role: std::borrow::Cow<'a, str>,
            }
            let Ok(message) = cache.ingest(raw) else {
                return Ok(());
            };
            let Ok(role) = serde_json::from_str::<Role<'_>>(message.raw().get()) else {
                return Ok(());
            };
            if role.role == "assistant" {
                replies.push(admission::witness_digest(message.raw().get().as_bytes()));
            }
        }
    }
    let Some(parent) =
        admission::fork_parent(&lane.mids.shared_store(), &input.session_id, &replies)?
    else {
        return Ok(());
    };
    tracing::warn!(
        reason = cortexkit_role_llm_runner::errors::FORK_UNSUPPORTED,
        parent = parent.as_deref().unwrap_or(""),
        "a new session carries a managed conversation's history"
    );
    Err(Stop(TransformOutcome::PeerRefused {
        code: cortexkit_role_llm_runner::errors::FORK_UNSUPPORTED.into(),
        message: format!(
            "{}: Forks aren't supported for Magic Context sessions; use undo instead.",
            cortexkit_role_llm_runner::errors::FORK_UNSUPPORTED
        ),
    }))
}

/// The provider context of a lineage that continues `held`'s history through the
/// prefix `logical` shares with it. `cut` is the conversation's Setup checkpoint
/// cut, if it has one. A lineage whose shared prefix ends before that cut numbers
/// from its first message instead, which changes numbers the prefix showed, so it
/// claims no descent: it inherits none of the old lineage's frozen bytes, and the
/// provider reads it from scratch.
fn provider_context(
    held: &HeldActor,
    known: &[SourceMessage],
    logical: &[Vec<u8>],
    session: &str,
    cut: Option<&str>,
) -> thalamus_core::mid::provider_context::ProviderContext {
    let last = known
        .iter()
        .zip(logical)
        .take_while(|(source, bytes)| source.ingest == **bytes)
        .last();
    let cut_lost = cut
        .and_then(|cut| known.iter().find(|source| source.mid == cut))
        .is_some_and(|cut| last.is_none_or(|(source, _)| source.ordinal < cut.ordinal));
    let last = last.filter(|_| !cut_lost);
    thalamus_core::mid::provider_context::ProviderContext {
        session: session.into(),
        descends_from: last.map(
            |(source, _)| thalamus_core::mid::provider_context::Descent {
                lineage_id: held.actor().lineage_id(),
                through_ordinal: source.ordinal,
            },
        ),
    }
}

/// The contract hashes the native message, not its read-entry envelope or tags.
/// Use the read surface's first-admitted body builder so notices cannot drift from
/// the bytes a compaction provider reads, including cache stripping and JSON numbers.
/// How a ride ended: the provider answered it, or a view_ready intake staged a
/// newer view while it was running.
pub(crate) enum RideEnd<T> {
    Answered(T),
    Delivered,
}

/// Await a ride, ending it early only when a view_ready intake staged a view newer
/// than the one staged when the ride began.
///
/// `RuntimeSession::ready` is a `Notify`, which keeps one permit for a notification
/// no task was waiting on, so a wake can be left over from an intake before this
/// ride started. Each wake is checked against the staged view version; a stale one
/// is consumed and the ride keeps running, so it never drops a ride the provider is
/// still answering.
pub(crate) async fn ride_until_delivered<T>(
    runtime: &RuntimeSession,
    ride: impl std::future::Future<Output = T>,
) -> RideEnd<T> {
    let staged = runtime.session.pending_version();
    tokio::pin!(ride);
    loop {
        tokio::select! {
            biased;
            answer = &mut ride => return RideEnd::Answered(answer),
            _ = runtime.ready.notified() => {
                if runtime.session.pending_version() > staged {
                    return RideEnd::Delivered;
                }
            }
        }
    }
}

pub(crate) fn notice_message(source: &SourceMessage) -> Result<Value, async_compaction::Error> {
    crate::runner_read::message_value(source, "", source.ordinal)
        .map_err(|_| async_compaction::Error("immutable read message unavailable".into()))
}
fn size(lane: &LaneInner, key: &str, body: &[u8]) -> u64 {
    let estimate = lane.usage_store.estimate_request(key, body);
    thalamus_core::decision_log::timing::estimate(estimate);
    estimate.tokens
}
fn advance(
    lane: &LaneInner,
    runtime: &RuntimeSession,
    input: &TransformInput,
    sources: &[SourceMessage],
    lineage: &str,
    estimate: u64,
    descent: Option<thalamus_runner_core::compaction::notice::Descent<'_>>,
) -> Result<(), Stop> {
    let newest = sources
        .last()
        .ok_or_else(|| fence("empty source history"))?;
    let body: Value =
        serde_json::from_slice(&input.body).map_err(|_| fence("request envelope is not JSON"))?;
    let message = notice_message(newest)?;
    let notice = runtime.session.advanced(NoticeInput {
        lineage,
        descent,
        through_ordinal: newest.ordinal,
        message: &message,
        est_tokens: estimate,
        model: body["model"]
            .as_str()
            .ok_or_else(|| fence("model missing"))?,
        window: Some(input.geometry.usable_hard),
        last_usage: None,
    })?;
    lane.notice_wake.notify_one();
    lane.step_stats.view_events(&notice.events);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run(
    lane: &LaneInner,
    input: &TransformInput,
    project: &str,
    prepared: Prepared<'_>,
    runtime: &Arc<RuntimeSession>,
    gate: tokio::sync::OwnedMutexGuard<()>,
    budget: &async_compaction::deadline::RequestBudget,
    lineage_request: Option<&thalamus_core::LineageRequest>,
) -> Result<TransformResult, Stop> {
    let Prepared {
        mut held,
        mut logical,
        key,
        snapshot_prefix,
        first_ordinal,
        wire_raw,
        installed,
        mut known,
        bound: _,
        isolated: probe,
    } = prepared;
    if admission::legacy_tag_rows(&held.actor(), &lane.tags, &runtime.reference)? {
        tracing::warn!(
            reason = "legacy_tag_rows",
            "per-part tags from an earlier build cannot be numbered under computed tags"
        );
        return Err(Stop(TransformOutcome::PeerRefused {
            code: "legacy_tag_rows".into(),
            message: "legacy_tag_rows: start a new native session; this store holds per-part tags from an earlier build".into(),
        }));
    }
    if admission::legacy_sync_tags(&held.actor())? {
        tracing::warn!(
            reason = "legacy_sync_tags",
            "synchronous tag state cannot be reused by the async runner"
        );
        return Err(Stop(TransformOutcome::PeerRefused {
            code: "legacy_sync_tags".into(),
            message: "legacy_sync_tags: start a new native session; stored synchronous tags cannot be renumbered".into(),
        }));
    }
    let session = runtime
        .binding
        .lock()
        .map_err(|_| unavailable("session binding poisoned"))?
        .session
        .clone();
    let cut = admission::setup_cut(&lane.tags, &runtime.reference)?;
    if held.scope().conversation_key != key {
        let context = provider_context(&held, &known, &logical, &session, cut.as_deref());
        let scope = lane
            .ledger
            .fork(held.scope(), &key, Some(context))
            .map_err(ledger_error)?;
        drop(held);
        held = lane.ledger.hold(scope).await.map_err(ledger_error)?;
        completion::reconcile_before_admission(&held.actor()).map_err(ledger_error)?;
        known = held.actor().sources().map_err(ledger_error)?;
    }
    let floor = runtime.session.recovery_generation_floor()?;
    if held.scope().epoch < floor {
        runtime.session.begin_branch(held.scope())?;
        drop(held);
        let _bus = runtime.bus_gate.lock().await;
        recover_branch_locked(lane, runtime)
            .await
            .map_err(unavailable)?;
        let scope = runtime
            .binding
            .lock()
            .map_err(|_| unavailable("session binding poisoned"))?
            .scope
            .clone();
        held = lane.ledger.hold(scope).await.map_err(ledger_error)?;
        known = held.actor().sources().map_err(ledger_error)?;
    }
    let matched = known
        .iter()
        .zip(&logical)
        .take_while(|(s, b)| s.ingest == **b)
        .count();
    let truncated = probe && matched == logical.len() && matched < known.len();
    let side =
        probe && known.len() >= 2 && logical.len() == known.len() && matched + 1 == known.len();
    let extra = if side {
        logical.split_off(matched)
    } else {
        Vec::new()
    };
    if matched < known.len() && !truncated && !side {
        if installed.is_some() {
            return Err(fence(
                "installed hook view no longer matches source history",
            ));
        }
        let context = provider_context(&held, &known, &logical, &session, cut.as_deref());
        let scope = lane
            .ledger
            .fork(held.scope(), &key, Some(context))
            .map_err(ledger_error)?;
        drop(held);
        held = lane.ledger.hold(scope).await.map_err(ledger_error)?;
        completion::reconcile_before_admission(&held.actor()).map_err(ledger_error)?;
        known.clear();
    }
    let lineage = held.actor().lineage_id();
    if lane
        .provider_contexts
        .load(&lineage)
        .map_err(|e| unavailable(e.to_string()))?
        .is_none()
    {
        lane.provider_contexts
            .get_or_insert(
                &lineage,
                thalamus_core::mid::provider_context::ProviderContext {
                    session: session.clone(),
                    descends_from: None,
                },
            )
            .map_err(|e| unavailable(e.to_string()))?;
    }
    let _admission = super::profile::phase(super::profile::ADMISSION);
    let at = now_ms() as i64;
    let mut sources = known;
    if held.actor().next_ordinal().map_err(ledger_error)? != sources.len() as u64 {
        return Err(fence("source ordinals are not contiguous"));
    }
    let conversation = admission::Conversation {
        reference: &runtime.reference,
        session_id: &input.session_id,
    };
    for (index, bytes) in logical.iter().enumerate().skip(sources.len()) {
        let provenance = wire_raw
            .iter()
            .find(|(at, _)| *at == index)
            .map(|(_, raw)| raw.get().as_bytes().to_vec())
            .unwrap_or_else(|| bytes.clone());
        let source = SourceMessage::native(index as u64, bytes.clone(), provenance);
        let admitted = admission::admit_witnessed(&held.actor(), source, at, Some(&conversation))?;
        sources.push(admitted.source);
    }
    let carried = logical.len();
    if first_ordinal as usize > carried
        || input.wire_message_count
            != snapshot_prefix.len() + carried - first_ordinal as usize + extra.len()
        || sources[..carried]
            .iter()
            .zip(&logical)
            .any(|(s, b)| s.ingest != *b)
    {
        return Err(fence("wire layout differs from immutable sources"));
    }
    let isolated = side || truncated;
    let completion =
        completion::open(lane, &held, &sources[..carried], isolated).map_err(ledger_error)?;
    // A side or truncated request replays the conversation's recorded Setup, so its
    // checkpoint is already known. Every other request freezes numbers only after
    // this turn's Setup answer has anchored them (below).
    if isolated {
        if let Some(setup) = runtime.session.recorded_setup()? {
            admission::honour_setup_checkpoint(
                &lane.tags,
                &runtime.reference,
                setup.checkpoint(),
                &sources,
            )?;
        }
        admission::freeze_all(&held.actor(), &lane.tags, &runtime.reference, &sources)?;
    }
    let binding = Binding {
        project: project.into(),
        session: session.clone(),
        session_id: input.session_id.clone(),
        agent_id: input.agent_id.clone(),
        provider: lane.module_id.clone(),
        scope: held.scope().clone(),
    };
    runtime.session.bind(&binding)?;
    *runtime
        .binding
        .lock()
        .map_err(|_| unavailable("session binding poisoned"))? = binding;
    if !side && !truncated {
        held.actor()
            .update_lane(|state| {
                state.snapshot = Some(thalamus_core::mid::cc_step_state::WireSnapshot {
                    prefix: snapshot_prefix,
                    first_ordinal,
                });
                Ok(())
            })
            .map_err(ledger_error)?;
    }
    drop(_admission);
    let original: Value =
        serde_json::from_slice(&input.body).map_err(|_| fence("invalid envelope"))?;
    let model_id = original["model"]
        .as_str()
        .ok_or_else(|| fence("model missing"))?;
    if isolated && runtime.session.recorded_setup()?.is_none() {
        return Err(unavailable("side_request_without_recorded_setup"));
    }
    let refresh = !isolated
        && runtime
            .session
            .main_model()?
            .is_some_and(|old| old != model_id);
    let guidance = runtime
        .session
        .guidance(
            runtime.provider.as_ref(),
            &lane.module_id,
            model_id,
            input.agent_id.is_some(),
            refresh,
        )
        .await?;
    let offered = original["tools"].as_array();
    let missing = guidance
        .tools
        .iter()
        .filter(|name| {
            !offered.is_some_and(|tools| {
                tools.iter().any(|tool| {
                    tool["name"].as_str()
                        == Some(format!("mcp__subc__magic-context_{name}").as_str())
                })
            })
        })
        .count();
    lane.step_stats.missing_tools(missing);
    let body = model::append_guidance(&input.body, &guidance.text)?;
    if isolated {
        let frozen = admission::served_all(&held.actor(), &sources)?;
        let plan = runtime.session.current_plan()?;
        let mut messages = model::assemble(&sources[..carried], &frozen[..carried], &plan)?;
        append_extra(&mut messages, &extra)?;
        let bytes = model::render(
            &body,
            &messages,
            input.extended_cache_ttl_offered,
            &lane.message_cache,
        )?;
        if size(lane, &key, &bytes) > input.geometry.usable_hard {
            return Err(unavailable(
                "side_request_context_ceiling: current_view_does_not_fit",
            ));
        }
        let version = runtime.session.applied_view().map(|v| v.view_version);
        let send = super::delivery::SendMetadata {
            version,
            request_id: request_id(&format!("{lineage}-side")),
            source_mids: messages.iter().filter_map(|m| m.mid.clone()).collect(),
            main: false,
        };
        let observer =
            super::delivery::TurnPublication::new(held, gate, runtime.clone(), &input.body, send)
                .map_err(unavailable)?;
        return Ok(completion::attach(
            TransformResult {
                outcome: TransformOutcome::Rewritten(bytes),
                conversation_key: Some(key.clone()),
                resolved_conversation_key: Some(key),
                surface_state: TransformSurfaceState::Inactive,
                row_version: None,
                send_permit: None,
                lineage_request: None,
                channel2_directive: None,
                response_reduce_sink: None,
                dispatch_observer: Some(thalamus_core::transform::DispatchHandle(Box::new(
                    observer,
                ))),
            },
            completion,
        ));
    }
    let mut setup = contract::setup::SetupRequest::new(
        &session,
        HARNESS_CLAUDE_CODE,
        request_id(&format!("{lineage}-setup")),
        guidance.composition,
        model_id,
        now_ms(),
    );
    setup.params.insert(
        "serializer_profile".into(),
        async_compaction::SERIALIZER_PROFILE.into(),
    );
    setup.lineage_id = Some(lineage.clone());
    setup.newest = sources.last().map(|s| contract::lineage::MessageRef {
        ordinal: s.ordinal,
        mid: s.mid.clone(),
    });
    setup.context_window = Some(input.geometry.usable_hard);
    setup.output_limit = original["max_tokens"].as_u64();
    let setup_outcome = runtime
        .session
        .setup(runtime.provider.as_ref(), &setup, lane.budgets.attach)
        .await;
    lane.step_stats
        .setup_refusal(runtime.session.last_setup_refusal());
    let setup = setup_outcome?;
    // The Setup answer's checkpoint is where numbering starts, so it is anchored
    // before any number of this conversation is frozen, on every answer (recorded or
    // fresh): a conversation that already has an anchor keeps it.
    admission::honour_setup_checkpoint(
        &lane.tags,
        &runtime.reference,
        setup.checkpoint(),
        &sources,
    )?;
    admission::freeze_all(&held.actor(), &lane.tags, &runtime.reference, &sources)?;
    if !side && !truncated {
        let envelope = thalamus_core::replace_messages_array(&input.body, &[])
            .map_err(|e| unavailable(e.to_string()))?;
        let context = RenderContext {
            envelope: String::from_utf8(envelope)
                .map_err(|_| fence("request context is not UTF-8"))?,
            window: input.geometry.usable_hard,
            extended_ttl: input.extended_cache_ttl_offered,
        };
        let context = serde_json::to_string(&context).map_err(|e| unavailable(e.to_string()))?;
        held.actor()
            .update_lane(|state| {
                state.status_template = Some(context);
                Ok(())
            })
            .map_err(ledger_error)?;
    }
    let surface = contract::digest::content_digest(
        &serde_json::json!({"system":original.get("system"),"tools":original.get("tools"),"guidance":guidance.digest}),
    );
    let mut rewrites = runtime.session.request_context(model_id, &surface)?;
    let sent_ttl = lineage_request
        .and_then(|r| r.previous_outgoing())
        .and_then(|p| p.ttl_ms);
    if let Some(cause) = prefix::rebuilding(lineage_request, &lineage, model_id, now_ms() as i64) {
        if !rewrites.contains(&cause) {
            rewrites.push(cause);
        }
    }
    for cause in &rewrites {
        let event = match cause {
            RideCause::TtlExpired => contract::notice::Event::TtlExpired,
            RideCause::ModelChange => contract::notice::Event::ModelChange,
            RideCause::SurfaceChange => contract::notice::Event::SurfaceChange,
            _ => continue,
        };
        runtime.session.queue_event(event, sent_ttl.is_some())?;
    }
    let frozen = admission::served_all(&held.actor(), &sources)?;
    let transcript = model::transcript(&sources)?;
    let harness = model::NativeHarness {
        cache: &lane.message_cache,
        sources: &sources,
        frozen: &frozen,
        body: &body,
        extended_ttl: input.extended_cache_ttl_offered,
        unwritten_prefix_binding: false,
    };
    let mut plan = boundary(
        runtime,
        &lineage,
        &transcript,
        &harness,
        &body,
        async_compaction::ApplyCause::Request,
    )?;
    let assembled =
        model::assemble(&sources[..carried], &frozen[..carried], &plan).and_then(|mut messages| {
            append_extra(&mut messages, &extra)
                .map_err(|_| async_compaction::Error("invalid side request".into()))?;
            let bytes = model::render(
                &body,
                &messages,
                input.extended_cache_ttl_offered,
                &lane.message_cache,
            )?;
            Ok((messages, bytes))
        });
    let mut estimate = assembled.as_ref().map_or_else(
        |_| size(lane, &key, &body),
        |(_, bytes)| size(lane, &key, bytes),
    );
    advance_with_descent(lane, runtime, input, &sources, &lineage, estimate)?;
    let (mut messages, mut bytes) = assembled?;
    let clock = Clock(tokio::time::Instant::now());
    let mut machine = runtime.session.ceiling_machine(budget, sent_ttl)?;
    for cause in rewrites.into_iter().take(1) {
        let Some(wait) = budget.pause_ms(10_000) else {
            tracing::info!(cause = ?cause, "rewrite ride skipped: request deadline exhausted");
            break;
        };
        let label = format!("{cause:?}");
        if let Ok(thalamus_runner_core::compaction::rides::Action::Ride(request)) =
            machine.rewrite_with_budget(&clock, cause, wait)
        {
            let ended = ride_until_delivered(
                runtime,
                machine.ride(&clock, runtime.provider.as_ref(), request),
            )
            .await;
            let view = match ended {
                RideEnd::Answered(view) => {
                    tracing::info!(
                        cause = %label,
                        view_version = ?view.as_ref().map(|view| view.view_version),
                        "rewrite ride answered"
                    );
                    view
                }
                RideEnd::Delivered => {
                    tracing::info!(
                        cause = %label,
                        "rewrite ride ended by a view delivered over the bus"
                    );
                    None
                }
            };
            if let Some(view) = view {
                runtime.session.intake(
                    &contract::notice::ViewReady::for_view(&view),
                    &view,
                    &lineage,
                    &transcript,
                )?;
            }
            plan = boundary(
                runtime,
                &lineage,
                &transcript,
                &harness,
                &body,
                async_compaction::ApplyCause::Request,
            )?;
            messages = model::assemble(&sources[..carried], &frozen[..carried], &plan)?;
            append_extra(&mut messages, &extra)?;
            bytes = model::render(
                &body,
                &messages,
                input.extended_cache_ttl_offered,
                &lane.message_cache,
            )?;
            estimate = size(lane, &key, &bytes);
            advance(lane, runtime, input, &sources, &lineage, estimate, None)?;
        }
    }
    use thalamus_runner_core::compaction::rides::Action;
    let version = runtime.session.applied_view().map(|v| v.view_version);
    let initial = runtime.session.begin_ceiling(
        &mut machine,
        &clock,
        estimate,
        input.geometry.usable_hard,
        version,
    )?;
    if let Action::Ride(request) = initial {
        let already = machine.poll(&clock, estimate, input.geometry.usable_hard, version);
        if already != Action::Send {
            let ended = ride_until_delivered(
                runtime,
                machine.ride(&clock, runtime.provider.as_ref(), request),
            )
            .await;
            let view = match ended {
                RideEnd::Answered(view) => {
                    tracing::info!(
                        view_version = ?view.as_ref().map(|view| view.view_version),
                        "ceiling ride answered"
                    );
                    view
                }
                RideEnd::Delivered => {
                    tracing::info!("ceiling ride ended by a view delivered over the bus");
                    None
                }
            };
            if let Some(view) = view {
                runtime.session.intake(
                    &contract::notice::ViewReady::for_view(&view),
                    &view,
                    &lineage,
                    &transcript,
                )?;
            }
        }
    } else if let Action::ContextCeiling {
        window,
        size,
        cause,
    } = initial
    {
        return Err(ceiling(cause, size, window));
    }
    loop {
        if machine.waiting().is_some() {
            plan = boundary(
                runtime,
                &lineage,
                &transcript,
                &harness,
                &body,
                async_compaction::ApplyCause::Ceiling,
            )?;
            messages = model::assemble(&sources[..carried], &frozen[..carried], &plan)?;
            append_extra(&mut messages, &extra)?;
            bytes = model::render(
                &body,
                &messages,
                input.extended_cache_ttl_offered,
                &lane.message_cache,
            )?;
            estimate = size(lane, &key, &bytes);
        }
        let version = runtime.session.applied_view().map(|v| v.view_version);
        match machine.poll(&clock, estimate, input.geometry.usable_hard, version) {
            Action::Send => break,
            Action::ContextCeiling {
                window,
                size,
                cause,
            } => {
                advance(lane, runtime, input, &sources, &lineage, estimate, None)?;
                return Err(ceiling(cause, size, window));
            }
            Action::Waiting(waiting) => {
                advance(lane, runtime, input, &sources, &lineage, estimate, None)?;
                use thalamus_runner_core::compaction::rides::Clock as _;
                let _wait =
                    thalamus_core::decision_log::timing::wait("compaction.wait_view", false);
                tokio::select! {_=runtime.ready.notified()=>{},_=clock.sleep_until(waiting.deadline_ms)=>{}}
            }
            Action::Ride(_) => return Err(unavailable("invalid ceiling state")),
        }
    }
    if let Some(view) = runtime.session.applied_view() {
        runtime
            .session
            .clear_overflow_after_newer_view(view.view_version)?;
    }
    advance(lane, runtime, input, &sources, &lineage, estimate, None)?;
    let version = runtime.session.applied_view().map(|v| v.view_version);
    lane.ttl_stats.record();
    let source_mids = messages.iter().filter_map(|m| m.mid.clone()).collect();
    let send = super::delivery::SendMetadata {
        version,
        request_id: request_id(&format!("{lineage}-send")),
        source_mids,
        main: true,
    };
    let observer =
        super::delivery::TurnPublication::new(held, gate, runtime.clone(), &input.body, send)
            .map_err(unavailable)?;
    Ok(completion::attach(
        TransformResult {
            outcome: TransformOutcome::Rewritten(bytes),
            conversation_key: Some(key.clone()),
            resolved_conversation_key: Some(key),
            surface_state: TransformSurfaceState::Inactive,
            row_version: None,
            send_permit: None,
            lineage_request: None,
            channel2_directive: None,
            response_reduce_sink: None,
            dispatch_observer: Some(thalamus_core::transform::DispatchHandle(Box::new(observer))),
        },
        completion,
    ))
}
fn append_extra(messages: &mut Vec<model::Message>, extra: &[Vec<u8>]) -> Result<(), Stop> {
    for raw in extra {
        messages.push(model::Message {
            raw: serde_json::from_slice(raw).map_err(|_| fence("side message is not JSON"))?,
            synthetic: false,
            mid: None,
        });
    }
    Ok(())
}
pub(super) fn boundary(
    runtime: &RuntimeSession,
    lineage: &str,
    transcript: &[thalamus_runner_core::compaction::Transcript],
    harness: &model::NativeHarness<'_>,
    body: &[u8],
    cause: async_compaction::ApplyCause,
) -> Result<Plan, Stop> {
    let _profile = super::profile::phase(super::profile::VIEWS);
    let state = runtime.session.boundary(
        lineage,
        harness.sources,
        transcript,
        harness,
        model::signed_policy(body, cause.lifts_signed_deferral()),
    )?;
    match state {
        Boundary::Initial => Ok(runtime.session.initial_plan()?),
        Boundary::View {
            version,
            plan,
            marker_due,
        } => {
            thalamus_core::decision_log::timing::view(version, cause.label());
            if let Some(cut) = marker_due {
                if !matches!(cause, async_compaction::ApplyCause::NativeCompact { .. }) {
                    runtime.session.marker_outcome(
                        version,
                        &cut.cut_id,
                        contract::notice::MarkerOutcome::Unknown,
                    )?;
                }
            }
            Ok(plan)
        }
    }
}
pub(super) fn resolve_marker(
    runtime: &RuntimeSession,
    observed: Option<(u64, u64)>,
) -> Result<(), Stop> {
    if let Some((version, cut)) = runtime.session.marker_due() {
        let outcome = if observed == Some((version, cut.through_ordinal.saturating_add(1))) {
            contract::notice::MarkerOutcome::Applied
        } else {
            contract::notice::MarkerOutcome::Unknown
        };
        runtime
            .session
            .marker_outcome(version, &cut.cut_id, outcome)?;
    }
    Ok(())
}
fn advance_with_descent(
    lane: &LaneInner,
    runtime: &RuntimeSession,
    input: &TransformInput,
    sources: &[SourceMessage],
    lineage: &str,
    estimate: u64,
) -> Result<(), Stop> {
    let context = lane
        .provider_contexts
        .load(lineage)
        .map_err(|e| unavailable(e.to_string()))?;
    if let Some(parent) = context.and_then(|c| c.descends_from) {
        let old = lane
            .ledger
            .lineage_sources(&parent.lineage_id)
            .map_err(ledger_error)?;
        let cut = usize::try_from(parent.through_ordinal)
            .ok()
            .and_then(|n| n.checked_add(1))
            .unwrap_or(0);
        if cut > 0
            && old.len() >= cut
            && sources.len() >= cut
            && old[..cut]
                .iter()
                .zip(sources)
                .all(|(a, b)| a.mid == b.mid && a.ingest == b.ingest)
        {
            let old = old[..cut]
                .iter()
                .map(|s| {
                    Ok(thalamus_runner_core::compaction::notice::ReadEntry {
                        ordinal: s.ordinal,
                        message: notice_message(s)?,
                    })
                })
                .collect::<Result<Vec<_>, Stop>>()?;
            let new = sources[..cut]
                .iter()
                .map(|s| {
                    Ok(thalamus_runner_core::compaction::notice::ReadEntry {
                        ordinal: s.ordinal,
                        message: notice_message(s)?,
                    })
                })
                .collect::<Result<Vec<_>, Stop>>()?;
            return advance(
                lane,
                runtime,
                input,
                sources,
                lineage,
                estimate,
                Some(thalamus_runner_core::compaction::notice::Descent {
                    lineage_id: &parent.lineage_id,
                    old: &old,
                    new: &new,
                }),
            );
        }
    }
    advance(lane, runtime, input, sources, lineage, estimate, None)
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct RenderContext {
    pub envelope: String,
    pub window: u64,
    pub extended_ttl: bool,
}

pub(super) async fn state_lost(
    lane: &LaneInner,
    runtime: &RuntimeSession,
    floors: async_compaction::RecoveryFloors,
) -> Result<(), String> {
    let _bus = runtime.bus_gate.lock().await;
    let binding = runtime
        .binding
        .lock()
        .map_err(|_| "session binding poisoned")?
        .clone();
    let key = lane
        .mids
        .current_conversation_key(&binding.session_id, binding.agent_id.as_deref())
        .map_err(|e| format!("recovery conversation: {e:?}"))?;
    let scope = runtime
        .session
        .pending_branch()
        .map_err(|e| e.to_string())?
        .map(|(old, _)| old)
        .unwrap_or(
            lane.ledger
                .current_scope(&binding.project, &key)
                .map_err(|e| e.to_string())?,
        );
    runtime
        .session
        .begin_state_loss(&scope, floors)
        .map_err(|e| e.to_string())?;
    recover_state_loss_locked(lane, runtime).await
}
pub(super) async fn recover_state_loss(
    lane: &LaneInner,
    runtime: &RuntimeSession,
) -> Result<(), String> {
    let _bus = runtime.bus_gate.lock().await;
    recover_state_loss_locked(lane, runtime).await?;
    recover_branch_locked(lane, runtime).await
}

async fn recover_branch_locked(lane: &LaneInner, runtime: &RuntimeSession) -> Result<(), String> {
    let binding = runtime
        .binding
        .lock()
        .map_err(|_| "session binding poisoned")?
        .clone();
    let floor = runtime
        .session
        .recovery_generation_floor()
        .map_err(|e| e.to_string())?;
    if floor == 0 {
        return Ok(());
    }
    if runtime
        .session
        .pending_branch()
        .map_err(|e| e.to_string())?
        .is_none()
    {
        let key = lane
            .mids
            .current_conversation_key(&binding.session_id, binding.agent_id.as_deref())
            .map_err(|e| format!("recovery conversation: {e:?}"))?;
        let scope = lane
            .ledger
            .current_scope(&binding.project, &key)
            .map_err(|e| e.to_string())?;
        if scope.epoch >= floor {
            return Ok(());
        }
        runtime
            .session
            .begin_branch(&scope)
            .map_err(|e| e.to_string())?;
    }
    let Some((original, target)) = runtime
        .session
        .pending_branch()
        .map_err(|e| e.to_string())?
    else {
        return Ok(());
    };
    let old = lane
        .ledger
        .hold(original.clone())
        .await
        .map_err(|e| e.to_string())?;
    let sources = old.actor().sources().map_err(|e| e.to_string())?;
    if sources
        .iter()
        .enumerate()
        .any(|(at, s)| s.ordinal != at as u64)
    {
        return Err("history_unreadable: recovered branch gap".into());
    }
    let current = lane
        .ledger
        .current_scope(&original.project, &original.conversation_key)
        .map_err(|e| e.to_string())?;
    let target = if let Some(target) = target {
        target
    } else if current != original && current.epoch >= floor {
        current
    } else {
        lane.ledger
            .fork_after_state_loss(&current, &binding.session, floor)
            .map_err(|e| e.to_string())?
    };
    runtime
        .session
        .target_branch(&target)
        .map_err(|e| e.to_string())?;
    let held = lane
        .ledger
        .hold(target.clone())
        .await
        .map_err(|e| e.to_string())?;
    runtime
        .session
        .reset_engine_for_branch()
        .map_err(|e| e.to_string())?;
    let conversation = admission::Conversation {
        reference: &runtime.reference,
        session_id: &binding.session_id,
    };
    for source in &sources {
        admission::admit_witnessed(
            &held.actor(),
            source.clone(),
            now_ms() as i64,
            Some(&conversation),
        )
        .map_err(|e| e.to_string())?;
    }
    if let Some(setup) = runtime
        .session
        .recorded_setup()
        .map_err(|e| e.to_string())?
    {
        admission::honour_setup_checkpoint(
            &lane.tags,
            &runtime.reference,
            setup.checkpoint(),
            &sources,
        )
        .map_err(|e| e.to_string())?;
    }
    admission::freeze_all(&held.actor(), &lane.tags, &runtime.reference, &sources)
        .map_err(|e| e.to_string())?;
    let old_state = old.actor().lane().map_err(|e| e.to_string())?;
    held.actor()
        .update_lane(|state| {
            state.snapshot = old_state.snapshot.clone();
            state.status_template = old_state.status_template.clone();
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    if let Some(bound) = old
        .actor()
        .service()
        .map_err(|e| e.to_string())?
        .served_through_ordinal
        .filter(|_| !sources.is_empty())
    {
        held.actor()
            .restore_served_bound(bound.min(sources.len() as u64 - 1))
            .map_err(|e| e.to_string())?;
    }
    lane.journal
        .copy_native_witness(&old.actor(), &held.actor())?;
    let binding = Binding {
        scope: target,
        ..binding
    };
    runtime.session.bind(&binding).map_err(|e| e.to_string())?;
    *runtime
        .binding
        .lock()
        .map_err(|_| "session binding poisoned")? = binding;
    runtime.session.finish_branch().map_err(|e| e.to_string())?;
    // Notices held back while the branch was pending can go out now.
    lane.notice_wake.notify_one();
    Ok(())
}
async fn recover_state_loss_locked(
    lane: &LaneInner,
    runtime: &RuntimeSession,
) -> Result<(), String> {
    let Some((original, floors)) = runtime
        .session
        .pending_state_loss()
        .map_err(|e| e.to_string())?
    else {
        return Ok(());
    };
    let old = lane
        .ledger
        .hold(original.clone())
        .await
        .map_err(|e| e.to_string())?;
    let sources = old.actor().sources().map_err(|e| e.to_string())?;
    if sources
        .iter()
        .enumerate()
        .any(|(at, s)| s.ordinal != at as u64)
    {
        return Err("history_unreadable: recovery source gap".into());
    }
    let old_state = old.actor().lane().map_err(|e| e.to_string())?;
    let served = old
        .actor()
        .service()
        .map_err(|e| e.to_string())?
        .served_through_ordinal;
    let binding = runtime
        .binding
        .lock()
        .map_err(|_| "session binding poisoned")?
        .clone();
    let current = lane
        .ledger
        .current_scope(&original.project, &original.conversation_key)
        .map_err(|e| e.to_string())?;
    let next = lane
        .ledger
        .fork_after_state_loss(&current, &binding.session, floors.lineage_generation)
        .map_err(|e| e.to_string())?;
    let held = lane
        .ledger
        .hold(next.clone())
        .await
        .map_err(|e| e.to_string())?;
    runtime
        .session
        .reset_engine_after_loss(floors.notice_seq)
        .map_err(|e| e.to_string())?;
    // Restored or lost, the conversation continues on the new lineage numbered from a
    // checkpoint at the restore bound: every number it shows is above any number the
    // model may have seen before. A whole-store restore keeps the exact source bytes,
    // and the new lineage freezes them again under the new numbers.
    lane.tags
        .restart(&runtime.reference, floors.tags)
        .map_err(|e| e.to_string())?;
    let at = now_ms() as i64;
    let conversation = admission::Conversation {
        reference: &runtime.reference,
        session_id: &binding.session_id,
    };
    for source in &sources {
        admission::admit_witnessed(&held.actor(), source.clone(), at, Some(&conversation))
            .map_err(|e| e.to_string())?;
    }
    admission::freeze_all(&held.actor(), &lane.tags, &runtime.reference, &sources)
        .map_err(|e| e.to_string())?;
    if let Some(bound) = served.filter(|_| !sources.is_empty()) {
        held.actor()
            .restore_served_bound(bound.min(sources.len() as u64 - 1))
            .map_err(|e| e.to_string())?;
    }
    held.actor()
        .update_lane(|state| {
            state.snapshot = old_state.snapshot.clone();
            state.status_template = old_state.status_template.clone();
            Ok(())
        })
        .map_err(|e| e.to_string())?;
    lane.journal
        .copy_native_witness(&old.actor(), &held.actor())?;
    let next_binding = Binding {
        scope: next.clone(),
        ..binding
    };
    runtime
        .session
        .bind(&next_binding)
        .map_err(|e| e.to_string())?;
    *runtime
        .binding
        .lock()
        .map_err(|_| "session binding poisoned")? = next_binding;
    if let (Some(last), Some(context)) = (sources.last(), old_state.status_template.as_deref()) {
        let context: RenderContext = serde_json::from_str(context)
            .map_err(|_| "history_unreadable: recovery request context")?;
        let envelope: Value = serde_json::from_str(&context.envelope)
            .map_err(|_| "history_unreadable: recovery envelope")?;
        let model = envelope["model"]
            .as_str()
            .ok_or("history_unreadable: recovery model")?;
        let frozen = admission::served_all(&held.actor(), &sources).map_err(|e| e.to_string())?;
        let body = thalamus_core::replace_messages_array(context.envelope.as_bytes(), &frozen)
            .map_err(|e| e.to_string())?;
        let estimate = lane
            .usage_store
            .estimate_request(&original.conversation_key, &body);
        let message = notice_message(last).map_err(|e| e.to_string())?;
        runtime
            .session
            .advanced(NoticeInput {
                lineage: &next.lineage_id(),
                descent: None,
                through_ordinal: last.ordinal,
                message: &message,
                est_tokens: estimate.tokens,
                model,
                window: Some(context.window),
                last_usage: None,
            })
            .map_err(|e| e.to_string())?;
    }
    runtime
        .session
        .finish_state_loss(floors)
        .map_err(|e| e.to_string())?;
    // Notices held back while recovery was pending can go out now.
    lane.notice_wake.notify_one();
    Ok(())
}
