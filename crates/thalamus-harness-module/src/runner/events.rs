//! Keeping the runner's records in step with the host, retention, and the durable event
//! stream `session.subscribe` serves.
//!
//! [`Runner::observe_locked`] is the one place runner state moves on its own: it reads
//! each pending receipt from the ledger and the host's rows, and records deliveries,
//! run starts, run ends and new messages, each with its stream event in the same
//! transaction. It runs after every mutating op, before every read, and from the
//! watcher whenever a receipt changes or a second passes with work outstanding.
use super::read::outcome;
use super::send::delivered_for;
use super::*;
use thalamus_harness::{
    contract::DeliveryId,
    ledger::{NotSentReason, Receipt, ReceiptState, Timestamp},
};

mod carry;
mod dead_lines;
mod recovery_pick;
mod relaunch;
#[cfg(test)]
mod relaunch_open_id_tests;
mod reseal;
mod standby;
#[cfg(test)]
mod test_support;

pub(crate) use carry::carry_concurrent_writes;
use relaunch::{frozen_selections, relaunch_open_id, same_registrations};

const WATCH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
pub(super) const RECOVERY_CONCURRENCY: usize = 4;
pub(super) const RECOVERY_WAIT: std::time::Duration = std::time::Duration::from_secs(30);
// The daemon allows 25 seconds for module shutdown. Use at most five seconds to seal
// runs, leaving time to tear down hosts even if a session lock or observation
// stalls. Runs left unsealed are recorded as runner_crash at the next start.
const SHUTDOWN_SEAL_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

fn interrupted_reason(recovering: bool, state: host::HostState, fallback: &str) -> String {
    if recovering {
        RUNNER_CRASH.into()
    } else if state == host::HostState::Ended {
        HOST_EXITED.into()
    } else {
        fallback.into()
    }
}

/// The run-error `cause` of a run whose prompt the runner proved never left the module on
/// either of its hand-overs: no adapter recorded it, so nothing was written toward the
/// host. One of the causes llm-runner names for `handover_failed` (an open string the
/// crate has no constant for).
pub(super) const HANDOVER_NOTHING_WRITTEN: &str =
    thalamus_harness::ledger::not_forwarded_causes::NOTHING_WRITTEN;

/// End `send` as never delivered, for `reason`: its words provably never reached a host.
/// Its kept prompt is cleared and it reads `delivered: not_sent` beside the mark, so a
/// build without the mark answers it as before. Its run, if it hadn't started, ends
/// `error` of class `host_unavailable` for that reason, otherwise `handover_failed`,
/// with `cause`, having taken no model step. A send joining a run already in progress
/// never ends that shared run. The caller's write must also retire the send's delivery in the ledger
/// (`Tx::retire_unhanded`), or write none of this.
pub(super) fn not_delivered(
    send: &mut SendRecord,
    runs: &mut [RunRecord],
    reason: &str,
    cause: Option<&str>,
    now: u64,
    events: &mut Vec<Value>,
    changed_runs: &mut BTreeSet<String>,
) {
    send.prompt = None;
    send.reconcile_deadline_ms = None;
    send.delivered = Some(Delivered::new("not_sent"));
    send.not_delivered = Some(NotDelivered {
        reason: reason.to_owned(),
    });
    let Some(run) = runs.iter_mut().find(|run| {
        run.run_id == send.run_id && run.send_id == send.send_id && run.state == "pending"
    }) else {
        return;
    };
    let class = if reason == cortexkit_role_llm_runner::send::REASON_HOST_UNAVAILABLE {
        cortexkit_role_llm_runner::errors::run_error_classes::HOST_UNAVAILABLE
    } else {
        cortexkit_role_llm_runner::errors::run_error_classes::HANDOVER_FAILED
    };
    let mut error = cortexkit_role_llm_runner::run::RunError::new(
        class,
        "the prompt was never handed to the host",
        cortexkit_role_llm_runner::errors::provider_codes::PROVIDER_ERROR,
    );
    if let Some(cause) = cause {
        error = error.with_cause(cause);
    }
    run.state = "error".into();
    run.reason = None;
    run.error = Some(serde_json::to_value(error).expect("run error is JSON"));
    run.ended_at = Some(now);
    changed_runs.insert(run.run_id.clone());
    events.push(json!({"event": "run_ended", "run_id": run.run_id, "state": run.state}));
}

/// Keep the error class each permanent refusal already used. An unreadable attachment
/// is a hand-over failure; retain its code as the cause rather than blaming the provider.
/// `detail` is the host's own words for the refusal, when it gave any: a managed-policy
/// refusal's message names the setting that refused, as it did before the refusal was
/// recorded on the delivery.
pub(super) fn permanent_handover_error(
    code: &str,
    detail: Option<&str>,
) -> cortexkit_role_llm_runner::run::RunError {
    use cortexkit_role_llm_runner::{
        errors::{provider_codes, run_error_classes},
        run::RunError,
    };
    match code {
        "host_configuration_invalid" | "host_version_unsupported" => RunError::new(
            run_error_classes::HOST_RELAUNCH_FAILED,
            "the session host could not be started",
            provider_codes::PROVIDER_ERROR,
        )
        .with_cause(code),
        thalamus_harness::ledger::ATTACHMENT_UNREADABLE => RunError::new(
            run_error_classes::HANDOVER_FAILED,
            "a stored attachment could not be read",
            provider_codes::PROVIDER_ERROR,
        )
        .with_cause(code),
        "host_policy_refused" => RunError::new(
            "runner",
            detail.unwrap_or("the host's policy refused the prompt"),
            code,
        )
        .with_reason(code),
        _ => RunError::new("provider", "the prompt could not be handed over", code),
    }
}

/// Only these durable pre-forward refusals prove that changing the host or prompt is
/// necessary. Unknown codes keep their existing receipt and error interpretation.
fn host_refused_error(
    code: &str,
    detail: Option<&str>,
) -> Option<cortexkit_role_llm_runner::run::RunError> {
    use cortexkit_role_llm_runner::{
        errors::{causes, provider_codes, run_error_classes},
        run::RunError,
    };
    let message = match code {
        causes::ATTACHMENT_UNREADABLE => "a stored attachment could not be read",
        causes::HOST_CONFIGURATION_INVALID | causes::HOST_VERSION_UNSUPPORTED => {
            "the session host could not be started"
        }
        causes::HOST_POLICY_REFUSED => detail.unwrap_or("the host's policy refused the prompt"),
        _ => return None,
    };
    let provider_code = if code == causes::HOST_POLICY_REFUSED {
        provider_codes::HOST_POLICY_REFUSED
    } else {
        provider_codes::PROVIDER_ERROR
    };
    Some(RunError::new(run_error_classes::HOST_REFUSED, message, provider_code).with_cause(code))
}

/// The error code of a run whose prompt the host's own turn took and ended without asking
/// the model ([`unsent_ending`]).
pub(super) const PROMPT_NOT_SENT: &str = "prompt_not_sent";

/// The state, and the error, a run ends with when the host's turn took its prompt and
/// ended as `ending` without a model request carrying it (`Host::ended_unsent`). No model
/// step ran, so a turn the host says completed gave no answer: the run ends `error`, of
/// class `permanent` since the same prompt would end the same way again, rather than
/// `completed` with no final message. A turn that failed ends with its error, and one that
/// was stopped ends `interrupted`, as a started run's turn would.
fn unsent_ending(
    ending: host::TurnEnding,
) -> (
    &'static str,
    Option<cortexkit_role_llm_runner::run::RunError>,
) {
    use cortexkit_role_llm_runner::run::{states, RunError};
    match ending {
        host::TurnEnding::Completed => (
            states::ERROR,
            Some(RunError::new(
                "permanent",
                "the host ended the turn without sending the prompt to the model",
                PROMPT_NOT_SENT,
            )),
        ),
        host::TurnEnding::Failed(error) => (states::ERROR, Some(*error)),
        host::TurnEnding::Interrupted | host::TurnEnding::HostExited => (states::INTERRUPTED, None),
    }
}

/// How a pass ends when the store no longer holds the session's runs as the pass read
/// them: something else wrote a run while the pass waited on the host with the session's
/// lock released. The pass is stale ([`super::io_phase::stale`]), so it writes nothing
/// and its caller drops it; the next pass reads the runs as they are now.
fn runs_changed(session_ref: &str) -> Error {
    tracing::info!(target: "runner", session = session_ref,
        "a run changed while a pass waited on its host; the pass writes nothing");
    Box::new(super::io_phase::Stale)
}

fn is_pi_promoted_steer(session: &SessionRecord, send: &SendRecord) -> bool {
    session.harness == crate::pi_head::HARNESS
        && send.delivery == "steer"
        && send.ordered.as_ref().is_some_and(|order| order.promoted)
}

fn defer_pi_promotion(session_ref: &str, send: &mut SendRecord, now: u64, reason: &str) -> bool {
    if send.reconcile_deadline_ms.is_some() {
        return false;
    }
    let deadline = now.saturating_add(DELIVERY_RECONCILE_WAIT_MS);
    send.reconcile_deadline_ms = Some(deadline);
    tracing::debug!(target: "runner", session = session_ref, send = %send.send_id, run = %send.run_id,
        reason, deadline, "deferring a Pi promotion reservation");
    true
}

fn pending_pi_promotions(session: &SessionRecord, sends: &[SendRecord]) -> Vec<(String, String)> {
    if session.harness != crate::pi_head::HARNESS
        || !tracing::enabled!(target: "runner", tracing::Level::DEBUG)
    {
        return Vec::new();
    }
    sends
        .iter()
        .filter(|send| {
            send.state == SendState::Accepted
                && send.delivered.as_ref().is_none_or(|d| d.r#as == "pending")
                && send.ordered.as_ref().is_some_and(|order| {
                    order.promoted && (send.delivery == "steer" || order.pi_resume.is_some())
                })
        })
        .map(|send| (send.send_id.clone(), send.run_id.clone()))
        .collect()
}

fn log_discarded_pi_promotions(session_ref: &str, phase: &str, promotions: &[(String, String)]) {
    for (send, run) in promotions {
        tracing::debug!(target: "runner", session = session_ref, send = %send, run = %run, phase,
            "a discarded observation held a pending Pi promotion");
    }
}

/// Put the end of every run that was already running ahead of the first event about a run
/// this pass started. One pass can see a held prompt land and the previous turn end; it
/// handles delivery receipts first, so without this the next run's `delivered` and
/// `run_started` are logged before the previous run's `run_ended`. A subscriber that
/// tracks one busy flag would then end up idle while the new run works. The moved events
/// keep their order, and so does everything else.
pub(super) fn observation_record_changed(
    before: &SessionRecord,
    after: &SessionRecord,
    relaunched: bool,
) -> bool {
    let whole_record_changed = || {
        #[cfg(test)]
        super::tests_sweep_cost::count("observe whole-record comparison", 1);
        store::session_parts::row_bytes(after) != store::session_parts::row_bytes(before)
    };
    if relaunched {
        return whole_record_changed();
    }
    let changed = after.last_activity != before.last_activity
        || after.parked != before.parked
        || after.change.relaunch_abort != before.change.relaunch_abort
        || after.change.relaunch_abort_run != before.change.relaunch_abort_run;
    #[cfg(any(test, feature = "test-support"))]
    if store::session_facts::shadow_enabled() {
        assert_eq!(
            changed,
            whole_record_changed(),
            "observation changed a session field outside its narrow comparison"
        );
    }
    changed
}

fn ends_before_starts(events: &mut Vec<Value>) {
    let started: BTreeSet<String> = events
        .iter()
        .filter(|event| event["event"] == "run_started")
        .filter_map(|event| event["run_id"].as_str().map(str::to_owned))
        .collect();
    let about_started = |event: &Value| {
        [&event["run_id"], &event["ref"]]
            .into_iter()
            .any(|id| id.as_str().is_some_and(|id| started.contains(id)))
    };
    let Some(first) = events.iter().position(about_started) else {
        return;
    };
    let earlier_end = |event: &Value| event["event"] == "run_ended" && !about_started(event);
    if !events[first..].iter().any(earlier_end) {
        return;
    }
    let tail = events.split_off(first);
    let (ends, rest): (Vec<Value>, Vec<Value>) = tail.into_iter().partition(earlier_end);
    events.extend(ends);
    events.extend(rest);
}

#[derive(Default)]
pub(super) struct Recovery {
    scan_needed: bool,
    running: bool,
    pending: BTreeSet<String>,
    active: BTreeSet<String>,
    priority: std::collections::VecDeque<String>,
    retries: BTreeMap<String, RecoveryRetry>,
}
struct RecoveryRetry {
    attempts: u32,
    last_error: String,
    next_attempt: tokio::time::Instant,
}

struct RecoveryPass<'a>(&'a Runner);
impl Drop for RecoveryPass<'_> {
    fn drop(&mut self) {
        let mut state = self.0.recovery.lock().unwrap_or_else(|p| p.into_inner());
        state.running = false;
        state.active.clear();
        drop(state);
        self.0.recovery_changed.notify_waiters();
    }
}

impl Runner {
    /// Whether the module may read this session's messages from the host on its own.
    /// Ordinals follow OpenCode's order, but a point read names one message without the
    /// host messages before it. A head carries on history OpenCode held before this
    /// module served it, and a relaunched host may hold messages written while it was
    /// stopped. Until the plugin's first step batch has reported that history, the
    /// module waits for that batch instead of numbering a later message ahead of it. A
    /// worker's first host began its history with this module, so it is captured unless a
    /// relaunch cleared the flag. An unreadable store answers no: skipping a read only
    /// defers the message to the plugin's batch.
    pub(super) fn host_captured(&self, session_ref: &str, session: &SessionRecord) -> bool {
        self.store
            .snapshot(session_ref, |tx| {
                let captured = tx.transport()?.1["host_captured"].clone();
                Ok(if session.head {
                    captured == true
                } else {
                    captured != false
                })
            })
            .unwrap_or(false)
    }

    /// Clears `host_captured` before a parked session's host is relaunched, whether a send
    /// or a read woke it: the host may hold messages written while it was stopped, which
    /// this module never numbered. Cleared before the launch, so the new plugin can't send
    /// a batch while the flag still says captured. Until an observed batch with messages
    /// sets it again, the plugin holds event-learned messages and reports the host's
    /// history first. Startup recovery doesn't come here: it reconciles a crashed host
    /// against its stored history itself.
    pub(super) fn host_uncaptured(&self, session_ref: &str) -> Result<(), Refusal> {
        self.store.write(session_ref, |tx| {
            let (_, mut state) = tx.transport()?;
            if state.is_object() {
                state["host_captured"] = json!(false);
                tx.put_transport(&state)?;
            }
            Ok(())
        })?;
        Ok(())
    }

    /// What an unordered steer is refused with while the run it would join is ending.
    pub(super) const RUN_ENDING: &'static str =
        "the run is ending: its host finished the turn and the run's end isn't recorded yet; retry";

    /// Refuse a steer sent without an ordered target, as transient, while the host reports
    /// Idle but the runner still holds the session's run active because the
    /// run's end isn't recorded yet. A steer let through there would be handed in as
    /// joining a turn that no longer exists. Retried a moment later, once the run's end
    /// is recorded, the steer starts the next turn instead.
    pub(super) async fn refuse_steer_while_run_ends(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Refusal> {
        let Some(session) = self.session(session_ref)? else {
            return Ok(());
        };
        if !self.host_captured(session_ref, &session) {
            return Ok(());
        }
        let active: bool = self.store.snapshot(session_ref, |tx| {
            Ok(tx
                .live_runs::<RunRecord>()?
                .iter()
                .any(|run| run.lineage == session.lineage && run.state == "active"))
        })?;
        if !active {
            return Ok(());
        }
        let Some(host) = &session.host else {
            return Ok(());
        };
        if matches!(
            self.session_io(
                session_ref,
                guard,
                self.host_for(&session)?.state(&session.key, &host.id)
            )
            .await?,
            Ok((host::HostState::Idle, _))
        ) {
            return Err(Refusal::transient(Self::RUN_ENDING));
        }
        Ok(())
    }
    /// Seal unfinished runs before the module tears down its hosts. If teardown is
    /// killed before the shutdown write commits, startup recovery records a crash instead.
    /// A run still waiting for its prompt to reach the host stays pending: the module's
    /// delivery ledger keeps that prompt queued across the restart, and the run starts
    /// when it lands, or ends when the host gives the prompt up.
    pub(crate) async fn shutdown(&self) -> Result<(), Error> {
        self.fence_restart_triggers();
        let sealing = self.seal_shutdown_runs(None);
        tokio::time::timeout(SHUTDOWN_SEAL_BUDGET, sealing).await?
    }

    /// [`Runner::shutdown`] for the sessions of one harness only. A restart that keeps
    /// OpenCode 2 and hosted Pi seals Claude Code's active runs here; the sessions on
    /// the held hosts are left open.
    pub(crate) async fn shutdown_harness(&self, harness: &str) -> Result<(), Error> {
        self.fence_restart_triggers();
        let sealing = self.seal_shutdown_runs(Some(harness));
        tokio::time::timeout(SHUTDOWN_SEAL_BUDGET, sealing).await?
    }

    /// Seal the active runs of every session, or with `only`, of that harness's sessions.
    async fn seal_shutdown_runs(&self, only: Option<&str>) -> Result<(), Error> {
        for session_ref in self.store.session_refs()? {
            if let Some(harness) = only {
                let record = self.store.snapshot(&session_ref, |tx| {
                    tx.session_projection::<(String, serde::de::IgnoredAny)>(&[
                        "$.harness",
                        "$.lineage",
                    ])
                })?;
                if record.is_none_or(|(of, _)| of != harness) {
                    continue;
                }
            }
            let mut _guard = Some(self.lock(&session_ref).await);
            self.observe_locked(&session_ref, &mut _guard).await;
            let now = self.now();
            self.store.write(&session_ref, |tx| {
                // The current lineage's runs the host took, found by their summaries. Only
                // a run being sealed is read with its calls, so the seal's budget isn't
                // spent reading every run the session ever had.
                for live in tx.live_runs::<RunRecord>()? {
                    if live.state == "active" {
                        let Some(mut run) = tx.run::<RunRecord>(&live.run_id)? else { continue };
                        if self.resume_after_restart() {
                            self.seal_restart_cut(tx, &mut run, now, RUNNER_SHUTDOWN)?;
                            continue;
                        }
                        run.state = "interrupted".into();
                        run.reason = Some(RUNNER_SHUTDOWN.into());
                        run.ended_at = Some(now);
                        tx.put_run(&run.run_id, &run)?;
                        tx.event(json!({"event":"run_ended", "run_id":run.run_id, "state":run.state, "reason":run.reason}));
                    }
                }
                Ok(())
            })?;
            self.publish_restart_wait(&session_ref)?;
            if let Some(mut session) = self
                .store
                .snapshot(&session_ref, |tx| tx.session::<SessionRecord>())?
            {
                if session.ended_reason.is_none() && !session.parked {
                    self.park_quiescent(&session_ref, &mut session, &mut _guard, true)
                        .await?;
                }
            }
        }
        Ok(())
    }

    /// Record the open runs on `session_ref`'s held host that the host has gone quiet on
    /// for `stall_ms`, or that none is, as this observation found them.
    fn note_held_stalls(&self, session_ref: &str, runs: Vec<String>, stall_ms: Option<u64>) {
        let mut stalls = self.held_stalls.lock().unwrap_or_else(|p| p.into_inner());
        if runs.is_empty() {
            stalls.remove(session_ref);
        } else {
            stalls.insert(session_ref.to_owned(), (runs, stall_ms.unwrap_or(0)));
        }
    }

    /// Why health is degraded by runs on held hosts gone quiet: each such run is left open
    /// for its host to end, and named here meanwhile. `None` while there is none.
    pub(crate) fn held_stall_reason(&self) -> Option<String> {
        let stalls = self.held_stalls.lock().unwrap_or_else(|p| p.into_inner());
        let named: Vec<String> = stalls
            .iter()
            .map(|(session, (runs, stall_ms))| {
                format!("{session} (runs {}, quiet {stall_ms} ms)", runs.join(", "))
            })
            .collect();
        (!named.is_empty()).then(|| {
            format!(
                "runs on a held host stay open while the host is quiet: {}",
                named.join("; ")
            )
        })
    }

    pub(super) fn defer_recovery(&self, session_ref: &str, error: &Error) {
        let reason = error
            .downcast_ref::<super::recovery::Failure>()
            .map(|failure| failure.reason.clone())
            .unwrap_or_else(|| "recovery_failed".into());
        let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
        let attempts = state
            .retries
            .get(session_ref)
            .map_or(1, |retry| retry.attempts.saturating_add(1));
        let delay = 5u64
            .saturating_mul(1u64 << attempts.saturating_sub(1).min(6))
            .min(300);
        state.pending.insert(session_ref.into());
        state.retries.insert(
            session_ref.into(),
            RecoveryRetry {
                attempts,
                last_error: reason,
                next_attempt: tokio::time::Instant::now() + std::time::Duration::from_secs(delay),
            },
        );
    }

    /// A memory-only snapshot: health does no store or host I/O for recovery status.
    pub fn recovery_status(&self) -> Value {
        let state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
        let now = tokio::time::Instant::now();
        let pending: Vec<_> = state.pending.iter().map(|key| {
            let retry = state.retries.get(key);
            json!({"session_ref":key,"active":state.active.contains(key),
                "attempts":retry.map_or(0, |retry| retry.attempts),
                "last_error":retry.map(|retry| retry.last_error.as_str()),
                "retry_in_ms":retry.map_or(0, |retry| retry.next_attempt.saturating_duration_since(now).as_millis() as u64)})
        }).collect();
        json!({"scanning":state.scan_needed,"running":state.running,"pending":pending,
            "late_landing_proofs":self.late_landing_proofs.load(std::sync::atomic::Ordering::Relaxed),
            "history_read_retries":self.history_read_retries.load(std::sync::atomic::Ordering::Relaxed),
            "history_changing_refusals":self.history_changing_refusals.load(std::sync::atomic::Ordering::Relaxed)})
    }
    pub(super) async fn observe(&self, session_ref: &str) {
        let mut guard = Some(self.lock(session_ref).await);
        self.observe_locked(session_ref, &mut guard).await;
    }

    /// A host with no event stream of its own, such as a person-started Pi, reports
    /// its state changes; observe the session as a host event would make it do.
    pub async fn host_reported(&self, session_ref: &str) {
        self.observe(session_ref).await;
    }

    pub(crate) fn close_steer_replays(&self) {
        for host in self.hosts.values() {
            host.close_steer_replays();
        }
    }

    /// Revisit outstanding work as soon as the host can serve its stored messages.
    /// Queue a wake-up even if the watcher has not started yet, as during startup.
    pub(crate) fn host_ready(&self) {
        self.wake.notify_one();
    }

    /// An idle Pi may have no further events. Give its pending promotion a sweep visit
    /// even if the observation that found it made no write.
    fn schedule_pi_promotion_follow_up(&self, session_ref: &str) {
        self.store.written.mark(session_ref);
        self.wake.notify_one();
    }

    /// Bring `session_ref`'s records up to date. Callers hold its lock.
    pub(super) async fn observe_locked(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) {
        self.observe_locked_inner(session_ref, guard, false).await;
    }

    /// The accepted hand-over task already holds the send gate, including for ordered
    /// sends whose delivery the observation chooses.
    pub(super) async fn observe_locked_at_send(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) {
        self.observe_locked_inner(session_ref, guard, true).await;
    }

    async fn observe_locked_inner(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        holds_send_gate: bool,
    ) {
        if super::recovery_reads::local_only() || self.has_moving_index(session_ref) {
            return;
        }
        match self
            .observe_inner(session_ref, false, guard, holds_send_gate)
            .await
        {
            Ok(_) => {
                if let Ok(Some(error)) = self.store.read(session_ref, |tx| {
                    Ok(tx.transport()?.1["ingest_error"]
                        .as_str()
                        .map(str::to_owned))
                }) {
                    self.observation_errors
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(session_ref.into(), error);
                    return;
                }
                self.observation_errors
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(session_ref);
            }
            Err(error) => {
                if super::io_phase::stale(&error) || self.has_moving_index(session_ref) {
                    return;
                }
                self.observation_errors
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(session_ref.into(), error.to_string());
                tracing::warn!(target: "runner", reason = "observe_failed", error = %error, "runner state was not refreshed");
            }
        }
    }

    pub(super) fn observed(&self, session_ref: &str) -> Result<(), Refusal> {
        // A move fences the indexed history, so a read needs no fresh host observation.
        // A released session still follows the separate held-elsewhere path.
        if self.has_moving_index(session_ref) {
            return Ok(());
        }
        match self
            .observation_errors
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
        {
            Some(message) if message.contains("entry_storage_too_large") => Err(Refusal::new(
                "entry_storage_too_large",
                "a host entry exceeds the runner storage limit",
                None,
            )),
            Some(_) if !super::recovery_reads::local_only() => {
                Err(Refusal::transient("transcript observation failed"))
            }
            Some(_) => Ok(()),
            None => Ok(()),
        }
    }

    fn has_moving_index(&self, session_ref: &str) -> bool {
        matches!(
            self.store.cuts.gate.check(session_ref),
            Err(crate::agent_data::freeze::Frozen::Moving(_))
        )
    }

    /// Relaunch the private host for a lineage whose host this module no longer holds
    /// (after a module restart, say), resuming the same native session.
    pub(super) async fn relaunch(
        &self,
        session_ref: &str,
        session: &mut SessionRecord,
    ) -> Result<(), super::recovery::Failure> {
        let _slot = self
            .relaunch_slots
            .acquire()
            .await
            .map_err(|_| super::recovery::Failure::transient("recovery_shutdown"))?;
        let mut launch = session.launch.clone();
        launch.server = session.recorded_server().map(str::to_owned);
        // The launch record names the model the session started on, and a host that
        // already holds the session puts it on the launch's model. A session selected to
        // run under another model since would be moved back to its first one, and the
        // next send would read that as a model picked in the host itself and make it
        // the selection. So a relaunch names the selection: the host stays where it is.
        let selection = &session.head_selection;
        if let Some(selected) = selection
            .current
            .as_ref()
            .map(super::head_selection::Choice::run_model)
            .or_else(|| selection.asked.clone())
        {
            launch.model = Some(crate::management::OpenModel {
                provider: selected.provider,
                id: selected.model,
            });
            launch.variant = selected.variant;
        }
        frozen_selections(launch.selections.make_mut(), &session.registrations);
        launch.open_id = relaunch_open_id(
            session_ref,
            session.lineage_no,
            session.launches,
            &launch.selections,
        );
        let selected_host = self
            .host_for(session)
            .map_err(|_| super::recovery::Failure::transient("host_unavailable"))?;
        let launched = selected_host
            .launch(&session.key, &launch, None)
            .await
            .map_err(|reply| super::recovery::Failure::refusal(&reply))?;
        // A host that installs the plan's tools itself (`reinstalls_in_place`) registers
        // none at launch: the module runs the session's frozen tools and the host installs
        // them on each request, so there is nothing a relaunch could have changed. Only a
        // host that registers its tools at launch is checked against the frozen set.
        if !selected_host.reinstalls_in_place()
            && !same_registrations(&launched.registrations, &session.registrations)
        {
            tracing::warn!(target: "runner", reason = "relaunch_tools_differ", session_ref,
                frozen = ?session.registrations, launched = ?launched.registrations,
                "a relaunched host registered other tools than the session froze");
            selected_host
                .stop(&session.key, &launched.session.id)
                .await
                .map_err(|_| super::recovery::Failure::transient("host_cleanup_unavailable"))?;
            return Err(super::recovery::Failure::refusal(
                &json!({"error":"plan_stale"}),
            ));
        }
        session.launch.native_id = Some(launched.session.native_id.clone());
        if let Some(paths) = launched.private_host_paths {
            session.launch.private_host_paths = Some(paths);
        }
        session.launch_commit = launched.commit;
        session.host = Some(launched.session);
        session.content = launched.content.or(session.content.take());
        session.host_model = launched.model;
        session.launches += 1;
        Ok(())
    }

    /// Mark recovery before spawning it, so requests cannot race its initial scan.
    /// The frame loop owns and aborts this future on disconnect.
    pub(crate) fn background_recovery(
        self: &Arc<Self>,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        self.recovery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .scan_needed = true;
        let runner = self.clone();
        async move {
            if let Err(error) = runner.recover_pending().await {
                tracing::warn!(target: "runner", reason = "recovery_scan_failed", error = %error, "startup recovery will retry from the watcher");
            }
            runner.resume_output_refs_at_start();
            // The part numbers of old messages, filled in the background a few sessions at
            // a time; nothing waits for it.
            runner.start_number_fill();
            runner.wake.notify_waiters();
            // Rows earlier builds left in tables nothing reads. Deleting them comes after
            // recovery, in short transactions, so it holds up no session.
            let reclaim = runner.clone();
            match tokio::task::spawn_blocking(move || {
                reclaim
                    .store
                    .reclaim_unread_rows(super::store::unread_rows::BATCH)
            })
            .await
            {
                Ok(Ok(reclaimed)) if reclaimed.rows > 0 => {
                    tracing::info!(target: "runner", rows = reclaimed.rows,
                        batches = reclaimed.batches,
                        longest_batch_ms = reclaimed.longest_batch.as_millis() as u64,
                        "deleted the rows of tables nothing reads");
                }
                Ok(Ok(_)) => {}
                Ok(Err(error)) => {
                    tracing::warn!(target: "runner", %error,
                        "the rows of tables nothing reads were not deleted; the next start tries again");
                }
                Err(error) => {
                    tracing::warn!(target: "runner", %error,
                        "the rows of tables nothing reads were not deleted; the next start tries again");
                }
            }
            // History lines a stop left part deleted, or that an earlier build never
            // deleted, go once at start; later sweeps take only sessions that move.
            if let Err(error) = runner.store.raise_sessions_with_dead_lines() {
                tracing::warn!(target: "runner", %error,
                    "dead history lines were not listed; the next start tries again");
            }
            runner.delete_changed_lines().await;
        }
    }

    /// A transient condition may clear and is retryable with the same request
    /// (llm-runner 0.3.2 CONTRACT.md §12.1, lines 1850 and 1856–1858).
    pub(super) fn recovery_ready(&self, session_ref: &str) -> Result<(), Refusal> {
        let state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
        if state.scan_needed || state.pending.contains(session_ref) {
            return Err(Refusal::transient(
                "the session is recovering after a module restart",
            ));
        }
        Ok(())
    }

    /// Marks the startup scan as needed before [`Self::background_recovery`] marks it, for
    /// a start that adopts a held host first: requests for that host's sessions wait for
    /// the scan instead of finding them neither recovered nor hosted. The scan
    /// `background_recovery` runs clears the mark.
    pub(crate) fn expect_recovery(&self) {
        self.recovery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .scan_needed = true;
    }

    /// Whether a live stored `harness` session, the one whose host names it `native`, is
    /// still waiting for this instance's recovery: the startup scan hasn't run, or the
    /// session's recovery hasn't finished. While nothing is left to recover this answers
    /// at once, without reading the store.
    pub(crate) fn recovering_native(&self, harness: &str, native: &str) -> Result<bool, Error> {
        {
            let state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
            if !state.scan_needed && state.pending.is_empty() {
                return Ok(false);
            }
        }
        if let Some(session_ref) = self.store.live_native_session(harness, native) {
            return Ok(self.recovery_ready(&session_ref).is_err());
        }
        Ok(false)
    }

    /// A requested session moves ahead of unstarted background work, never ahead
    /// of an already-running host. Notifications, not a timer, signal its completion.
    pub(super) async fn wait_for_recovery(
        &self,
        session_ref: &str,
        deadline: tokio::time::Instant,
    ) -> Result<(), Refusal> {
        // A session whose recovery already failed retries on its own schedule. A caller
        // that would only reach the deadline before that retry is refused at once, with
        // the wait, rather than held until its deadline; and it doesn't move the retry
        // forward, so callers can't keep a failing recovery running back to back.
        let retry_due = {
            let state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
            (state.pending.contains(session_ref) && !state.active.contains(session_ref))
                .then(|| {
                    state
                        .retries
                        .get(session_ref)
                        .map(|retry| retry.next_attempt)
                })
                .flatten()
        };
        if let Some(next) = retry_due {
            if next > deadline {
                let wait_ms = next
                    .saturating_duration_since(tokio::time::Instant::now())
                    .as_millis() as u64;
                return Err(Refusal::new(
                    errors::TRANSIENT,
                    "the session's recovery failed and retries later",
                    Some(json!({"reason": "recovery_pending", "retry_after_ms": wait_ms.max(1)})),
                ));
            }
        }
        tokio::time::timeout_at(deadline, async {
            let mut requested = retry_due.is_some();
            loop {
                let changed = self.recovery_changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                {
                    let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
                    if !state.scan_needed && !state.pending.contains(session_ref) {
                        return;
                    }
                    if !requested
                        && !state.active.contains(session_ref)
                        && !state.priority.iter().any(|queued| queued == session_ref)
                    {
                        state.priority.push_back(session_ref.to_owned());
                    }
                }
                if !requested {
                    self.recovery_priority.notify_one();
                    self.wake.notify_one();
                    requested = true;
                }
                changed.await;
            }
        })
        .await
        .map_err(|_| {
            // Name what the operation waited on: a startup scan, or this session's own
            // recovery and why it is still pending.
            let state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
            let retry = state.retries.get(session_ref);
            tracing::warn!(target: "runner", session_ref = %session_ref,
                scan_needed = state.scan_needed, running = state.running,
                pending = state.pending.contains(session_ref),
                active = state.active.contains(session_ref),
                attempts = retry.map(|retry| retry.attempts),
                last_error = retry.map(|retry| retry.last_error.as_str()),
                "an operation's deadline passed while it waited for session recovery");
            Refusal::transient("session recovery did not finish within the operation deadline")
        })
    }

    /// Explicit recovery is also used by restart tests without the wire loop.
    pub async fn recover(&self) -> Result<(), Error> {
        self.recovery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .scan_needed = true;
        self.recover_pending().await
    }

    // `Runner::sweep` calls this first, and it waits for each pending session's lock. So
    // one busy pending session delays the whole sweep, although the sweep's own loop
    // over sessions skips busy ones. Removing that wait needs recovery scheduled per
    // session.
    async fn recover_pending(&self) -> Result<(), Error> {
        use futures_util::{stream::FuturesUnordered, StreamExt};
        {
            let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
            if state.running {
                return Ok(());
            }
            state.running = true;
        }
        let _pass = RecoveryPass(self);
        let scan = self
            .recovery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .scan_needed;
        if scan {
            let refs = self.store.session_refs()?;
            let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
            state.pending.extend(refs);
            state.scan_needed = false;
            drop(state);
            self.recovery_changed.notify_waiters();
        }
        let mut attempted = BTreeSet::new();
        // Where the pass's walk over pending sessions stopped ([`Recovery::next_candidate`]).
        let mut cursor: Option<String> = None;
        let mut jobs = FuturesUnordered::new();
        loop {
            let queues_changed = self.outbox_changed();
            tokio::pin!(queues_changed);
            queues_changed.as_mut().enable();
            let mut queue_deadline = None;
            while jobs.len() < RECOVERY_CONCURRENCY {
                // Sessions this pick found waiting on their outbox.
                let mut waiting = BTreeSet::new();
                let mut next = None;
                loop {
                    let found = self
                        .recovery
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .next_candidate(
                            &attempted,
                            &waiting,
                            cursor.as_ref(),
                            tokio::time::Instant::now(),
                        );
                    let Some((candidate, prioritized)) = found else {
                        break;
                    };
                    if !prioritized {
                        cursor = Some(candidate.clone());
                    }
                    if let Some(deadline) = self
                        .outbox_recovery_deadline(&candidate, super::outbox::DRAIN_BOUND)
                        .await
                    {
                        queue_deadline = Some(
                            queue_deadline
                                .map_or(deadline, |old: tokio::time::Instant| old.min(deadline)),
                        );
                        waiting.insert(candidate);
                    } else {
                        next = Some(candidate);
                        break;
                    }
                }
                let Some(session_ref) = next else {
                    break;
                };
                {
                    let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
                    let Recovery {
                        priority, pending, ..
                    } = &mut *state;
                    priority.retain(|key| key != &session_ref && pending.contains(key));
                    state.active.insert(session_ref.clone());
                }
                attempted.insert(session_ref.clone());
                jobs.push(async move {
                    let result = self.recover_session(&session_ref).await;
                    (session_ref, result)
                });
            }
            if jobs.is_empty() && queue_deadline.is_none() {
                break;
            }
            let (session_ref, result) = tokio::select! {
                result = jobs.next(), if !jobs.is_empty() => result.expect("recovery jobs checked nonempty"),
                _ = self.recovery_priority.notified() => continue,
                _ = queues_changed => continue,
                _ = async { if let Some(deadline) = queue_deadline { tokio::time::sleep_until(deadline).await } }, if queue_deadline.is_some() => continue,
            };
            self.recovery
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .active
                .remove(&session_ref);
            if let Err(error) = result {
                self.defer_recovery(&session_ref, &error);
                tracing::warn!(target: "runner", reason = "session_recovery_failed", session_ref = %session_ref, error = %error, "session recovery will retry from the watcher");
            } else {
                let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
                state.pending.remove(&session_ref);
                state.retries.remove(&session_ref);
            }
            self.recovery_changed.notify_waiters();
        }
        Ok(())
    }

    /// Intake can add message records while recovery reads the host without the session
    /// lock. Start again from the new records before deferring to the watcher; a host
    /// that keeps changing, or any other failure, still uses the watcher's backoff.
    async fn recover_session(&self, session_ref: &str) -> Result<(), Error> {
        for attempt in 0..3 {
            match self.recover_session_once(session_ref).await {
                Err(error) if super::io_phase::stale(&error) && attempt < 2 => continue,
                result => return result,
            }
        }
        unreachable!("the last recovery attempt returns its result")
    }

    /// Commit the informational record before host I/O, releasing the session lock for
    /// each host call and checking the records again when it returns.
    async fn recover_session_once(&self, session_ref: &str) -> Result<(), Error> {
        let mut _guard = Some(self.lock(session_ref).await);
        self.host_waiting(session_ref, None)?;
        let Some(mut session) = self
            .store
            .read(session_ref, |tx| tx.session::<SessionRecord>())?
        else {
            return Ok(());
        };
        // A session of a restored store that may run on a held host is repaired before
        // anything else here acts on it (`restored`): until then its operations wait.
        session = self
            .repair_restored(session_ref, session, &mut _guard)
            .await?;
        if session.harness == crate::pi_head::HARNESS {
            self.store
                .write(session_ref, |tx| tx.prune_stored_pi_live_calls())?;
        }
        if session.expired_at.is_some() || self.expiry(session_ref, &session).is_some() {
            // Send, sweep and recovery share the send gate so only one of them
            // withdraws calls while expiry releases the session lock.
            drop(_guard.take());
            let _gate = self.send_gate(session_ref).await;
            _guard = Some(self.lock(session_ref).await);
            let Some(current) = self
                .store
                .read(session_ref, |tx| tx.session::<SessionRecord>())?
            else {
                return Ok(());
            };
            if current.expired_at.is_some() || self.expiry(session_ref, &current).is_some() {
                self.expire(session_ref, current, &mut _guard).await?;
                return Ok(());
            }
            session = current;
        }
        if session.ended_reason.is_some() {
            return Ok(());
        }
        if self.resume_after_restart() {
            if session.harness == crate::claude_code::HARNESS {
                // This host sends its requests through a gateway that died with the old
                // module. Unlike a held host, its in-flight request cannot survive.
                self.seal_session_restart_locked(session_ref, RUNNER_CRASH)?;
            }
            self.settle_restart_wait(session_ref, session.relaunch_failure.as_deref())?;
        }
        if self.bind_standby_for_recovery(session_ref, &session)? {
            return Ok(());
        }
        // A recorded permanent failure already settled recovery. Leave queued sends
        // for the next host instead of retrying the launch after every restart.
        if session.parked
            && (session
                .relaunch_failure
                .as_deref()
                .is_some_and(super::recovery::Failure::is_permanent_reason)
                || self.quiescent(session_ref))
        {
            return Ok(());
        }
        let declared_before = billing::declared_part(&session);
        // Read before the write and in SQL: decoding every send and run here held the
        // store's writer for as long as the session's history.
        let (unhanded, indeterminate) = self.store.snapshot(session_ref, |tx| tx.resume_lists())?;
        self.store.write(session_ref, |tx| {
                tx.event(json!({"event":"resume", "replays":"stored_transcript_and_receipts",
                    "redoes":{"host_admission":session.launch.native_id, "unhanded_sends":unhanded}, "indeterminate":indeterminate}));
                Ok(())
            })?;
        if self
            .park_quiescent(session_ref, &mut session, &mut _guard, true)
            .await?
        {
            return Ok(());
        }
        if self
            .host_for(&session)?
            .holder_managed(session.content.as_ref())
        {
            return self
                .recover_held_session(session_ref, session, &mut _guard)
                .await;
        }
        // The record as read before the relaunch waits on the host without the session's
        // lock: only the members the relaunch changed are written back, onto the record as
        // the store holds it then, so a member another writer changed meanwhile stays.
        let read = session.clone();
        if let Err(failure) = self
            .session_io(
                session_ref,
                &mut _guard,
                self.relaunch(session_ref, &mut session),
            )
            .await?
        {
            if !failure.permanent {
                self.host_waiting(session_ref, Some("host_start_failed"))?;
                return Err(failure.into());
            }
            self.relaunch_failed(
                session_ref,
                &mut session,
                &failure.reason,
                Some(RUNNER_CRASH),
            )?;
            return Ok(());
        } else {
            session.relaunch_failure = None;
            session.parked = false;
        }
        let patch = super::record_patch::RecordPatch::between(&read, &session);
        session = self
            .write_patch(session_ref, &patch, |_, _| Ok(()))?
            .map(|(written, ())| written)
            .ok_or("session vanished during crash reconciliation")?;
        self.publish_billing_change(Some(declared_before), &session)?;
        if session.parked_recovery {
            self.store
                .write(session_ref, |tx| tx.clear_parked_recovery())?
                .ok_or("session vanished during crash reconciliation")?;
        }
        self.recover_structured_submit(session_ref, &session, &mut _guard)
            .await?;
        self.observe_inner(session_ref, true, &mut _guard, false)
            .await?;
        if session.restore_recovery {
            self.store
                .write(session_ref, |tx| tx.clear_restore_recovery())?;
        }
        if self.cut_work_pending(session_ref)? {
            drop(_guard.take());
            self.prepare_window(session_ref).await?;
        }
        Ok(())
    }

    /// [`Self::recover_session`] for a session on a host its holder keeps, which outlived
    /// the old instance and was adopted, never launched again: the session resumes on it as
    /// the host knows it now (OpenCode 2's adopted server, a Pi head attached again). A host
    /// that doesn't know the session yet (its server Unknown, its Pi not attached again)
    /// leaves the session as it is with its runs open, and it resumes once the host knows
    /// it. Nothing is sealed or cut, and only the members the resume changed are written,
    /// onto the record as the store holds it then. The runs end from the host's own
    /// evidence as the observation reads it, never from the restart.
    async fn recover_held_session(
        &self,
        session_ref: &str,
        mut session: SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        let read = session.clone();
        match self
            .session_io(session_ref, guard, self.relaunch(session_ref, &mut session))
            .await?
        {
            Ok(()) => {
                session.relaunch_failure = None;
                session.parked = false;
                let patch = super::record_patch::RecordPatch::between(&read, &session);
                // The resume can name the session's host anew, which is part of what the
                // billing reader is told about the session.
                if let Some((written, ())) = self.write_patch(session_ref, &patch, |_, _| Ok(()))? {
                    self.publish_billing_change(Some(billing::declared_part(&read)), &written)?;
                }
                // Reattached: what the host was handed before the restart and hasn't
                // shown landing is settled from the host's evidence within a bound.
                let unproven = self.handed_unproven(session_ref, &session)?;
                self.reattach_evidence
                    .open(session_ref, Some(self.now()), unproven);
            }
            Err(failure) if !failure.permanent => {
                self.host_waiting(session_ref, Some("host_start_failed"))?;
                return Err(failure.into());
            }
            Err(failure) => {
                // The host doesn't know the session yet: the bound on what it was handed
                // before the restart starts once the host is read again.
                let unproven = self.handed_unproven(session_ref, &session)?;
                self.reattach_evidence.open(session_ref, None, unproven);
                match self.host_for(&session)?.awaiting_reattach(&failure.reason) {
                    Some(waiting) => {
                        self.host_waiting(session_ref, Some("host_unreachable"))?;
                        tracing::info!(target: "runner", session_ref, code = %failure.reason, "{waiting}");
                    }
                    // Nothing says this session resumes: it stays as it is, and its runs end
                    // only from its host's evidence.
                    None => {
                        self.settle_restart_wait(session_ref, Some(&failure.reason))?;
                        tracing::warn!(target: "runner", session_ref, code = %failure.reason,
                            "a session on a held host was refused its resume for good; it is left as it is, its runs ending only from its host's evidence");
                    }
                }
            }
        }
        self.drain_deferred_interrupts(session_ref, guard).await?;
        // Recovery is done once the session resumed: it seals nothing, so its first
        // observation is an ordinary one, which every operation and the watcher run again.
        // One that fails (the session changed meanwhile, as when the held host's end ended
        // its runs) leaves the session recovered rather than waiting on a retry.
        if let Err(error) = self.observe_inner(session_ref, false, guard, false).await {
            tracing::info!(target: "runner", session_ref, %error,
                "a held session's first observation after the restart runs again later");
        }
        // A held session a restored store moved to a new history line is recovered now:
        // left set, the flag would keep the session from ever parking again.
        if session.restore_recovery {
            self.store
                .write(session_ref, |tx| tx.clear_restore_recovery())?;
        }
        Ok(())
    }

    /// Reconcile outstanding receipts and open runs from indexed window witnesses.
    /// Whether the lineage's newest reply asked for tool results the host hasn't sent yet
    /// ([`super::tool_result::due`]). The reply is read from the harness with no store
    /// connection held, and kept for the next read of it. `Ok(None)` when the harness
    /// can't serve it right now: unreachable, or holding a copy that no longer matches the
    /// digest the runner stored it under. The caller holds the session's lock, which a
    /// read the harness must answer releases ([`Runner::fill_bodies_unlocked`]); the error
    /// is that read finding the session changed meanwhile.
    async fn newest_reply_due(
        &self,
        session_ref: &str,
        lineage: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Option<bool>, Error> {
        let newest = match self.store.snapshot(session_ref, |tx| {
            let mut newest: Vec<_> = tx.newest_assistant_index(lineage)?.into_iter().collect();
            let read = tx.body_read(&mut newest)?;
            Ok((newest, read))
        }) {
            Ok((newest, read)) => self
                .fill_bodies_unlocked(
                    session_ref,
                    guard,
                    newest,
                    read.map(store::entries::BodyRead::cached),
                )
                .await?
                .map_err(|error| Box::new(error) as Error),
            Err(error) => Err(error),
        };
        match newest {
            Ok(newest) => Ok(Some(super::tool_result::due(&super::read::parse_indexed(
                newest
                    .into_iter()
                    .map(|entry| {
                        let raw = serde_json::value::RawValue::from_string(entry.raw)
                            .expect("stored JSON");
                        (entry.mid, raw)
                    })
                    .collect(),
            )))),
            Err(error) => {
                tracing::warn!(target: "runner", session = %session_ref, %error, "the newest reply can't be read from the harness; a send whose delivery depends on it waits");
                Ok(None)
            }
        }
    }

    /// [`store::entries::fill_bodies_later`] for a caller holding `session_ref`'s lock.
    /// Bodies the runner holds, or read lately, are filled in at once. Any the harness
    /// must serve are read with the lock released ([`Runner::session_io`]): that read can
    /// be an HTTP request to a server every session shares, and nothing waits on a host
    /// while holding a session's lock. The outer error is the session changing while the
    /// lock was released, which makes the caller's pass stale
    /// ([`super::io_phase::stale`]); the inner one is the read's.
    pub(super) async fn fill_bodies_unlocked(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        mut entries: Vec<store::entries::Entry>,
        read: Option<store::entries::BodyRead>,
    ) -> Result<rusqlite::Result<Vec<store::entries::Entry>>, Error> {
        if !store::entries::needs_harness(&mut entries, read.as_ref()) {
            return Ok(Ok(entries));
        }
        self.session_io(
            session_ref,
            guard,
            store::entries::fill_bodies_later(entries, read),
        )
        .await
    }

    /// [`store::entries::fill_each_later`] for a caller holding `session_ref`'s lock,
    /// released for a read the harness must answer as in [`Self::fill_bodies_unlocked`].
    pub(super) async fn fill_each_unlocked(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        mut entries: Vec<store::entries::Entry>,
        read: Option<store::entries::BodyRead>,
    ) -> Result<rusqlite::Result<Vec<Option<store::entries::Entry>>>, Error> {
        if !store::entries::needs_harness(&mut entries, read.as_ref()) {
            // Every body is held, so this read asks the harness nothing.
            return Ok(store::entries::fill_each_later(entries, read).await);
        }
        self.session_io(
            session_ref,
            guard,
            store::entries::fill_each_later(entries, read),
        )
        .await
    }

    /// Answers the host state the observation found, or `Unknown` when it has no usable
    /// one: it did not ask the host, or the host's state could not be read.
    async fn observe_inner(
        &self,
        session_ref: &str,
        recovering: bool,
        guard: &mut Option<super::session_lock::SessionGuard>,
        holds_send_gate: bool,
    ) -> Result<host::HostState, Error> {
        self.store.cuts.gate.check(session_ref)?;
        #[cfg(test)]
        let load = super::tests_sweep_cost::work("observe initial full record load");
        let session = self
            .store
            .read(session_ref, |tx| tx.session::<SessionRecord>());
        #[cfg(test)]
        drop(load);
        self.host_waiting_on(
            session_ref,
            None,
            session
                .as_ref()
                .ok()
                .and_then(Option::as_ref)
                .map(|s| s.lineage.as_str()),
        )?;
        let Some(mut session) = session? else {
            return Ok(host::HostState::Unknown);
        };
        if self.waits_for_restart(session_ref)? {
            return Ok(host::HostState::Busy);
        }
        if session.expired_at.is_some() {
            self.dispatched_calls.forget(session_ref);
            return Ok(host::HostState::Unknown);
        }
        if session.parked {
            self.dispatched_calls.forget(session_ref);
            return Ok(host::HostState::Unknown);
        }
        if self.host_drain_phase(&session) == Some(super::host_drain::Phase::Stopping) {
            return Ok(host::HostState::Unknown);
        }
        if self.observation_waits_for_standby(session_ref, &session)? {
            return Ok(host::HostState::Unknown);
        }
        // The record as this pass read it, before it releases the session lock for host
        // I/O; see `carry_concurrent_writes`. Boxed: the pass's future is held across
        // every host call, and a second inline record overflows a test thread's stack.
        #[cfg(test)]
        let clone = super::tests_sweep_cost::work("observe full record clone");
        let original = Box::new(session.clone());
        #[cfg(test)]
        drop(clone);
        if !recovering {
            self.drain_deferred_interrupts(session_ref, guard).await?;
        }

        let Some(host) = session.host.clone() else {
            self.host_waiting(session_ref, Some("host_unreachable"))?;
            return Ok(host::HostState::Unknown);
        };
        // A host its holder keeps outlived any restart: its runs end from its own evidence,
        // never from a restart's inference or a module clock, and it is never launched
        // again.
        let holder_managed = self
            .host_for(&session)?
            .holder_managed(session.content.as_ref());
        let recovering = recovering && !holder_managed;
        // Noted before the host's state is read, with the session's lock released: a call
        // handed out while the read waits belongs to a turn it didn't see.
        let mut read_at = self.dispatch_mark();
        let mut state = self
            .session_io(
                session_ref,
                guard,
                self.host_for(&session)?.state(&session.key, &host.id),
            )
            .await?;
        let mut relaunched = false;
        let mut _move_relaunch = None;
        if matches!(
            state,
            Err(thalamus_harness::read_surface::ReadError::NotAdmitted)
        ) && session.ended_reason.is_none()
            && !holder_managed
        {
            if self
                .park_quiescent(session_ref, &mut session, guard, true)
                .await?
            {
                return Ok(host::HostState::Unknown);
            }
            _move_relaunch = Some(
                self.store
                    .cuts
                    .gate
                    .enter(session_ref, crate::agent_data::freeze::Work::Write)?,
            );
            match self
                .session_io(session_ref, guard, self.relaunch(session_ref, &mut session))
                .await?
            {
                Ok(()) => {
                    relaunched = true;
                    let host = session.host.clone().expect("relaunch sets the host");
                    read_at = self.dispatch_mark();
                    state = self
                        .session_io(
                            session_ref,
                            guard,
                            self.host_for(&session)?.state(&session.key, &host.id),
                        )
                        .await?;
                }
                Err(failure) => {
                    if !failure.permanent {
                        self.host_waiting(session_ref, Some("host_start_failed"))?;
                        let error: Error = failure.into();
                        if !self
                            .recovery
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .active
                            .contains(session_ref)
                        {
                            self.defer_recovery(session_ref, &error);
                        }
                        return Err(error);
                    }
                    self.relaunch_failed(
                        session_ref,
                        &mut session,
                        &failure.reason,
                        Some(HOST_EXITED),
                    )?;
                    return Ok(host::HostState::Unknown);
                }
            }
        }
        let host = session.host.clone().expect("host checked above");
        let state = match state {
            _ if session.ended_reason.is_some() => host::HostState::Ended,
            Ok((state, _)) => state,
            // A held host that doesn't know the session yet may still be adopted.
            Err(thalamus_harness::read_surface::ReadError::NotAdmitted) if !holder_managed => {
                host::HostState::Ended
            }
            Err(_) => host::HostState::Unknown,
        };
        if state == host::HostState::Unknown {
            self.host_waiting(session_ref, Some("host_unreachable"))?;
        } else if let Some(cause) = self
            .host_for(&session)?
            .unavailable_cause(&session.key, &host.id)
        {
            self.host_waiting(session_ref, Some(cause))?;
        }
        // No step runs on an ended host, so no call of it is out. An idle host has none
        // running either, but only as of the read: a call handed out since then belongs
        // to a turn that started after it, and stays.
        match state {
            host::HostState::Ended => self.dispatched_calls.forget(session_ref),
            host::HostState::Idle => self.dispatched_calls.forget_before(session_ref, read_at),
            _ => {}
        }
        // A user turn stored while a delivery was out with no entry named yet may now be
        // known as that delivery's, or, once none is out, as a person's: give it its run
        // before the runs below are read.
        self.settle_deferred_turns(session_ref, &session).await?;
        // A steer the host took in with a later run than its own belongs to that run.
        self.join_late_steers(session_ref, &session)?;
        let mut sends: Vec<SendRecord> = self
            .store
            .read(session_ref, |tx| tx.live_sends_on(&session.lineage))?;
        let pi_promotions = pending_pi_promotions(&session, &sends);
        let has_pi_promotion = session.harness == crate::pi_head::HARNESS
            && sends
                .iter()
                .any(|send| is_pi_promoted_steer(&session, send));
        if session.harness == crate::pi_head::HARNESS
            && sends.iter().any(|send| {
                send.ordered
                    .as_ref()
                    .is_some_and(|order| order.pi_resume.is_some())
            })
        {
            if let Some((run_id, resume)) = self.pending_pi_promotion(session_ref)? {
                // This prompt is already in Pi's history, ahead of any queued send.
                // Give its turn the next request before handing Pi any more words.
                if state == host::HostState::Ended {
                    tracing::debug!(target: "runner", session = session_ref, run = %run_id, mid = %resume.mid,
                        reason = "host_ended", "abandoning a reserved Pi promotion");
                    self.abandon_pi_promotion(session_ref, &run_id)?;
                    return Ok(state);
                }
                if state == host::HostState::Idle {
                    if let Some(send) = sends.iter().find(|send| send.run_id == run_id) {
                        if let Some(_flight) = self.claim_delivery_offer(&send.delivery_id) {
                            let allowed = self
                                .session_io(
                                    session_ref,
                                    guard,
                                    self.pi_promotion_trigger_pending(session_ref, &resume.trigger),
                                )
                                .await??;
                            if !allowed {
                                tracing::debug!(target: "runner", session = session_ref, send = %send.send_id,
                                    run = %run_id, mid = %resume.mid, reason = "journal_no_longer_authorizes_trigger",
                                    "abandoning a reserved Pi promotion");
                                self.abandon_pi_promotion(session_ref, &run_id)?;
                                return Ok(state);
                            }
                            let adapter = self.host_for(&session)?;
                            tracing::debug!(target: "runner", session = session_ref, send = %send.send_id,
                                run = %run_id, mid = %resume.mid, trigger = %resume.trigger,
                                "calling Pi's resume command for a reserved promotion");
                            let answer = self
                                .session_io_host(
                                    session_ref,
                                    guard,
                                    adapter.restart_turn(
                                        &session.key,
                                        &host.id,
                                        &resume.trigger,
                                        Some(&send.delivery_id),
                                    ),
                                )
                                .await?;
                            tracing::debug!(target: "runner", session = session_ref, send = %send.send_id,
                                run = %run_id, trigger = %resume.trigger, result = ?answer,
                                "Pi promotion resume command returned");
                            if answer.is_err() {
                                self.abandon_pi_promotion(session_ref, &run_id)?;
                                return Ok(state);
                            }
                        }
                    }
                }
                return Ok(host::HostState::Busy);
            }
        }
        // A recovered interrupt must finish stopping the previous turn before its prompt
        // is delivered. A send with tools to install at run start also holds the send
        // gate so no other prompt reaches the old process. Neither path waits for the gate.
        let tool_boundary = self.tool_change_at_run_start(&session).is_some()
            && sends
                .iter()
                .any(|send| send.state == SendState::Accepted && send.delivered.is_none());
        let needs_gate = sends.iter().any(|send| send.interrupt_target.is_some()) || tool_boundary;
        let _send_gate = if needs_gate && !(holds_send_gate && tool_boundary) {
            match self.send_mutex(session_ref).try_lock_owned() {
                Ok(gate) => Some(gate),
                Err(_) => return Ok(state),
            }
        } else {
            None
        };
        // Confirm handed-off inputs before choosing modes for older queued sends.
        // A newly landed owner input can open the run those sends must join.
        sends.sort_by_key(|send| send.delivery.is_empty());
        // The runs are read once and held for the whole pass, which releases the session's
        // lock each time it waits on the host. Those waits check the session and its
        // window, not its runs (`io_phase`), and a run can change with neither: another
        // pass ends it by a refused step, its owner cancels it, a tool call is handed
        // back. So the runs are also kept as stored (`stored_runs`), and each write of
        // this pass's runs below first requires the store to hold them unchanged.
        let (mut runs, mut stored_runs): (Vec<RunRecord>, _) =
            self.store.read(session_ref, |tx| {
                Ok((
                    tx.live_runs_on(&session.lineage)?,
                    tx.live_run_rows_on(&session.lineage)?,
                ))
            })?;
        // Before any landing below is read: a steer that becomes a run of its own must
        // land on that run, not on the stopped one it was handed into.
        self.start_runs_for_untaken_steers(
            session_ref,
            &session,
            &host.id,
            (&mut runs, &mut sends),
            &mut stored_runs,
        )?;
        // History intake and a host update both hold starts, not joins. The intake's end
        // or the replacement host's readiness observes the waiting sends again.
        let starts_held =
            self.intake_running(session_ref) || self.host_drain_phase(&session).is_some();
        // A queued ordered send cannot start a run. Reserve the next owner's
        // pending run so its steers can be staged before that input starts the
        // host, rather than racing the first model request's transform.
        let starting = (!starts_held
            && state == host::HostState::Idle
            && !runs.iter().any(|run| run.state == "active"))
        .then(|| {
            sends.iter().find_map(|send| {
                (send.ordered.is_none()
                    && send.state == SendState::Accepted
                    && send.delivered.is_none()
                    && runs
                        .iter()
                        .any(|run| run.run_id == send.run_id && run.state == "pending"))
                .then(|| (send.send_id.clone(), send.run_id.clone()))
            })
        })
        .flatten();
        // A host that stages steers takes the steers reserved for that run before the
        // owner's input starts it. A host that takes steers as deliveries runs a steer
        // handed to an idle session as a turn of its own, and parks the owner's input behind
        // that turn (OpenCode 2's inbox), so the run would wait unstarted while a turn runs
        // without it. There the owner's input goes first, and the steers reserved for its
        // run follow it in the same pass, joining the turn it started.
        let steers_delivered =
            self.host_for(&session)?.steer_handoff() == host::SteerHandoff::Delivered;
        if let Some((starting_id, _)) = &starting {
            if steers_delivered {
                sends.sort_by_key(|send| (&send.send_id != starting_id, send.ordered.is_none()));
            } else {
                sends.sort_by_key(|send| send.ordered.is_none());
            }
        }
        // Whether this pass found the owner's input that starts the reserved run with its
        // host: handed over, or landed.
        let mut start_handed = false;
        let mut bindings = Vec::new();
        for send in &sends {
            let ids = self
                .receipts
                .record(&DeliveryId(send.delivery_id.clone()))?
                .and_then(|receipt| receipt.host_metadata);
            if let Some(ids) = ids {
                bindings.push((ids.message_id.0, send.run_id.as_str()));
            }
        }
        // Idle receipts normally have nothing new to attribute. Check against the
        // indexed ownership and reply rows before taking the shared writer.
        let needs_attribution = self.store.snapshot(session_ref, |tx| {
            for (mid, run) in &bindings {
                if tx.needs_receipt_attribution(&session.lineage, mid, run)? {
                    return Ok(true);
                }
            }
            Ok(false)
        })?;
        if needs_attribution {
            self.store.write(session_ref, |tx| {
                for (mid, run) in &bindings {
                    if tx.needs_receipt_attribution(&session.lineage, mid, run)? {
                        tx.attribute_receipt(&session.lineage, mid, run, None)?;
                    }
                }
                Ok(())
            })?;
        }
        let open_tools = self.store.snapshot(session_ref, |tx| {
            for run in runs.iter().filter(|run| run.state == "active") {
                if tx.has_open_calls(&run.run_id)? {
                    return Ok(true);
                }
            }
            Ok(false)
        })?;
        // A plan tool call handed out since the newest stored reply: its result is still
        // to be sent, though a host that stores a reply only once its step has finished
        // holds no row showing the call yet (`dispatched_calls`).
        let calls_out = self.dispatched_calls.any(session_ref);
        let active_before: BTreeSet<_> = runs
            .iter()
            .filter(|r| r.state == "active")
            .map(|r| r.run_id.clone())
            .collect();
        let mut events = Vec::new();
        let mut changed_sends = Vec::new();
        let mut host_not_ready = false;
        let mut changed_runs = BTreeSet::new();
        // Sends given a new delivery id this pass, from the id they had: their uploads move
        // to the new one in the pass's write.
        let mut moved_uploads = Vec::new();
        // Deliveries of sends this pass ends as never delivered. The pass's write retires
        // each in the ledger, so none can reach a host after it, or writes nothing.
        let mut retire = Vec::new();
        let now = self.now();
        // A prompt the idle host refused before its first model step (an unknown model,
        // say) has no answer to end its run, so the host's own report ends it.
        let refused = if state == host::HostState::Idle {
            self.session_io_host(
                session_ref,
                guard,
                self.host_for(&session)?
                    .refused_prompt(&session.key, &host.id),
            )
            .await?
        } else {
            None
        };
        // A refused model step ends only the run it belonged to. A record whose run is no
        // longer waiting (it ended, or the lineage moved on) is dropped unused.
        let refusal = self.store.read(session_ref, |tx| tx.step_refusal())?;
        let waits_for_limit_stop = self.host_for(&session)?.waits_for_limit_stop_record();
        let limit_stop = refusal
            .as_ref()
            .filter(|refusal| waits_for_limit_stop && refusal.stops_at_run_limit());
        let waiting = |run: &RunRecord| {
            run.lineage == session.lineage && matches!(run.state.as_str(), "active" | "pending")
        };
        let refusal_live = refusal.as_ref().is_some_and(|refusal| {
            runs.iter()
                .any(|r| r.run_id == refusal.run_id && waiting(r))
        });
        let mut refusal_stale = false;
        if let Some(unused) = refusal.as_ref().filter(|_| !refusal_live) {
            let known = runs.iter().find(|r| r.run_id == unused.run_id);
            // This pass read the runs above and has since waited on the host with the
            // session's lock released. A run it doesn't know may have started, and had its
            // step refused, in that time: its record is kept for the pass that reads the
            // run, which ends it. Only the store can tell that run from one long gone.
            let started_since = known.is_none()
                && self
                    .store
                    .read(session_ref, |tx| tx.run::<RunRecord>(&unused.run_id))?
                    .is_some_and(|run| waiting(&run));
            if !started_since {
                // Said in the log because a run whose record is dropped ends as its host
                // reports, without the refusal's code.
                tracing::info!(target: "runner", session = session_ref, run = %unused.run_id,
                    reason = %unused.reason,
                    run_state = known.map(|r| r.state.as_str()),
                    on_this_line = known.map(|r| r.lineage == session.lineage),
                    "a refused step's record is dropped: its run is no longer waiting");
                refusal_stale = true;
            }
        }
        let refusal_error = refusal
            .as_ref()
            .filter(|_| refusal_live && limit_stop.is_none())
            .map(|refusal| (refusal.run_id.clone(), refusal.run_error(&session)));
        let mut refusal_reported = false;
        let mut pi_reservation = None;
        // Receipt reconciliation reads only the message named by an uncertain handoff.
        // A failed point read is not evidence that the handoff did not land.
        let mut point_read = false;
        // Whether the lineage's newest reply asked for tool results not sent yet: read
        // from the harness only once a send's delivery choice needs it, and at most once
        // a pass. `Some(None)` when the harness couldn't serve that reply.
        let mut newest_reply_due: Option<Option<bool>> = None;
        // The delivery modes the session's harness takes, as this runner names turn notes.
        let describe = self.delivery_describe(&session.harness);
        for (index, send) in sends.iter_mut().enumerate() {
            if send.lineage != session.lineage || send.state != SendState::Accepted {
                continue;
            }
            if send.delivered.as_ref().is_some_and(|d| {
                d.is_delivered() || (d.r#as == "unknown" && send.reconcile_deadline_ms.is_none())
            }) {
                continue;
            }
            if send
                .ordered
                .as_ref()
                .is_some_and(|order| order.withdraw_requested)
            {
                continue;
            }
            // Do not settle an unfinished offer or let a later prompt pass it. A
            // receipt past acceptance can still be read while the host call finishes:
            // the host may need an observation to serve the model's first step.
            if self.delivery_offer_in_flight(&send.delivery_id)
                && self
                    .receipts
                    .record(&DeliveryId(send.delivery_id.clone()))?
                    .is_none_or(|receipt| receipt.state == ReceiptState::Accepted)
            {
                break;
            }
            if let Some(ordered) = send.ordered.as_mut().filter(|_| send.delivery.is_empty()) {
                if ordered.expires_at_ms.is_some_and(|at| now >= at) {
                    send.state = SendState::Expired;
                    send.prompt = None;
                    changed_sends.push(index);
                    events.push(json!({"event": "send_expired", "send_id": send.send_id}));
                    continue;
                }
                let busy = state != host::HostState::Idle || starting.is_some();
                if ordered.staged
                    && !ordered.tool_result_passed
                    && ordered.modes.first()
                        == Some(&cortexkit_role_llm_runner::delivery_order::Mode::ToolResult)
                {
                    continue;
                }
                let tool_due = if !busy || ordered.tool_result_passed {
                    false
                } else if open_tools || calls_out {
                    true
                } else {
                    if newest_reply_due.is_none() {
                        newest_reply_due = Some(
                            self.newest_reply_due(session_ref, &session.lineage, guard)
                                .await?,
                        );
                    }
                    match newest_reply_due.flatten() {
                        Some(due) => due,
                        // Whether a tool result is due is unknown until the harness serves
                        // the reply again, so the send's delivery isn't chosen yet.
                        None => continue,
                    }
                };
                // A turn note goes out only with a tool result sent for the first time,
                // and only while the session's model takes notes; such a send is held
                // for that model request, which lands it (`land_request_rides`). A
                // request on another model falls through there instead.
                let turn_note = tool_due
                    && session.turn_notes.supports_current()
                    && send
                        .prompt
                        .as_deref()
                        .is_some_and(|text| super::turn_notes::eligible(ordered, text));
                let Some(mode) =
                    super::delivery::choose(ordered, busy, tool_due, turn_note, &describe)
                else {
                    continue;
                };
                if matches!(
                    mode,
                    cortexkit_role_llm_runner::delivery_order::Mode::ToolResult
                        | cortexkit_role_llm_runner::delivery_order::Mode::TurnSystem
                        | cortexkit_role_llm_runner::delivery_order::Mode::TurnSystemCleared
                ) {
                    // Held for the model step that sends the tool result, which lands
                    // it (`tool_result_step`); a step without one leaves it here, and
                    // the next boundary falls through to the list's next mode.
                    continue;
                }
                let drain = self.host_drain_phase(&session);
                if drain == Some(super::host_drain::Phase::Stopping)
                    || ((starts_held || drain.is_some())
                        && mode != cortexkit_role_llm_runner::delivery_order::Mode::Steer)
                {
                    continue;
                }
                #[cfg(any(test, feature = "test-support"))]
                if mode == cortexkit_role_llm_runner::delivery_order::Mode::IdleStart
                    && super::test_queue::held(session_ref)
                {
                    continue;
                }
                let active = runs.iter_mut().rev().find(|r| {
                    r.lineage == session.lineage
                        && (r.state == "active"
                            || starting.as_ref().is_some_and(|(_, run)| run == &r.run_id))
                });
                if mode == cortexkit_role_llm_runner::delivery_order::Mode::Steer
                    && active.is_none()
                {
                    continue;
                }
                ordered.landed_as = Some(mode);
                send.delivery = if mode == cortexkit_role_llm_runner::delivery_order::Mode::Steer {
                    "steer"
                } else {
                    "queue"
                }
                .into();
                let chosen_from = send.delivery_id.clone();
                if let Some(active) = active.filter(|_| send.delivery == "steer") {
                    send.run_id = active.run_id.clone();
                    if let Some(base) = send.delivery_id.strip_suffix(":start") {
                        send.delivery_id = format!("{base}:join");
                    }
                    active.steers.push(send.send_id.clone());
                    changed_runs.insert(active.run_id.clone());
                } else {
                    runs.push(RunRecord {
                        held_calls: Vec::new(),
                        restart: None,
                        tag_rendered: session.render_tags,
                        directives: send.directives.clone().unwrap_or_default(),
                        run_id: send.run_id.clone(),
                        lineage: session.lineage.clone(),
                        send_id: send.send_id.clone(),
                        state: "pending".into(),
                        reason: None,
                        error: None,
                        end_detail: None,
                        context_ceiling: None,
                        calls: vec![],
                        call_cursors: BTreeMap::new(),
                        calls_lineage_changed: false,
                        start_message: None,
                        steers: vec![],
                        cancel_requested: false,
                        started_at: None,
                        ended_at: None,
                        structured_output: None,
                        structured_request: send.structured_request.clone(),
                        accepted_submits: Vec::new(),
                        // Provisional, as for a send's run: the head reports a run whose
                        // prompt was handed to the host as active before it lands, and
                        // its stamp then. Landing overwrites it from the plan in effect.
                        rich_ui: super::rich_ui::for_start(&session),
                        route_decision_id: send.route_decision_id.clone(),
                        model: send.model.clone(),
                        effort_change_cache: None,
                        // Provisional like the stamp: landing fixes it as the run starts.
                        cache: super::cache_policy::of_frozen(&session.frozen),
                    });
                    changed_runs.insert(send.run_id.clone());
                }
                // Freeze the chosen mode and run before handing anything to the host.
                // Recovery must repeat this handoff, not choose a different boundary.
                // A send that joins the running run is handed over under its `:join`
                // delivery, so the uploads it named under `:start` go with it; without
                // them the host would post the send without its files.
                let written = self.store.write(session_ref, |tx| {
                    if tx.live_run_rows()? != stored_runs
                        || !tx.send::<SendRecord>(&send.send_id)?.is_some_and(|stored| {
                            stored.state == SendState::Accepted
                                && stored.delivery.is_empty()
                                && stored.delivery_id == chosen_from
                        })
                    {
                        return Ok(None);
                    }
                    tx.put_send(&send.send_id, send)?;
                    if send.delivery_id != chosen_from {
                        tx.copy_send_uploads(&chosen_from, &send.delivery_id)?;
                    }
                    for run in runs.iter().filter(|r| changed_runs.contains(&r.run_id)) {
                        tx.put_run_state(&run.run_id, run)?;
                    }
                    // What this pass has now written is what a later write must find.
                    Ok(Some(tx.live_run_rows()?))
                })?;
                let Some(written) = written else {
                    log_discarded_pi_promotions(session_ref, "choose_delivery", &pi_promotions);
                    if has_pi_promotion {
                        self.schedule_pi_promotion_follow_up(session_ref);
                    }
                    return Err(runs_changed(session_ref));
                };
                stored_runs = written;
                changed_sends.push(index);
            }
            // An ordered steer joins a model loop that is still running. OpenCode stores a
            // no-reply row without restarting a stopped loop, so a row posted after the
            // loop stopped would never reach the model; it would also become the run's
            // newest input, which no answer follows, so the run would never read as
            // finished. Until
            // its row is handed to the host, a steer whose run has ended, or whose host is
            // idle or gone (other than ahead of the owner input it is reserved for), cannot
            // land now: it expires if it carries an expiry, and otherwise returns to the
            // queue for a later run. While the host's state is unknown it waits.
            if send.delivery == "steer" && send.ordered.is_some() {
                let receipt = self
                    .receipts
                    .record(&DeliveryId(send.delivery_id.clone()))?;
                // A delivered-handoff host can still hold the steer in its inbox when
                // cancellation stops the run before a step takes it. Withdraw that
                // inbox entry, then prove its row is absent before reusing the words
                // for a new turn. A failed read or withdrawal leaves it unresolved.
                let reserved = starting
                    .as_ref()
                    .is_some_and(|(_, run)| *run == send.run_id);
                let stopped =
                    matches!(state, host::HostState::Idle | host::HostState::Ended) && !reserved;
                if stopped
                    && self.host_for(&session)?.landing_proves_step()
                    && receipt.as_ref().is_some_and(|receipt| {
                        matches!(
                            receipt.state,
                            ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
                        )
                    })
                {
                    if let Some(ids) = receipt.as_ref().and_then(|r| r.host_metadata.as_ref()) {
                        let host_adapter = self.host_for(&session)?.clone();
                        let withdrawn = self
                            .session_io_host(
                                session_ref,
                                guard,
                                host_adapter.withdraw_unstored(
                                    &session.key,
                                    &host.id,
                                    &ids.message_id.0,
                                ),
                            )
                            .await?
                            .is_ok();
                        if withdrawn
                            && matches!(
                                self.session_io(
                                    session_ref,
                                    guard,
                                    host_adapter.message(&session.key, &host.id, &ids.message_id.0),
                                )
                                .await?,
                                Ok(None)
                            )
                        {
                            let current = self
                                .receipts
                                .record(&DeliveryId(send.delivery_id.clone()))?;
                            if current.as_ref().is_some_and(|r| {
                                matches!(
                                    r.state,
                                    ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
                                )
                            }) {
                                self.requeue_unlanded_steer(
                                    session_ref,
                                    send,
                                    current.as_ref(),
                                    &mut runs,
                                    &mut changed_runs,
                                    &mut events,
                                    now,
                                )?;
                                changed_sends.push(index);
                                continue;
                            }
                        }
                    }
                }
                if receipt
                    .as_ref()
                    .is_none_or(|receipt| receipt.state == ReceiptState::Accepted)
                {
                    let reserved = starting
                        .as_ref()
                        .is_some_and(|(_, run)| *run == send.run_id);
                    // Handed alone to an idle session, it would start a turn of its own.
                    // It waits as it is until the reserved run's own input is with the
                    // host, handed over earlier in this pass. When that input is never
                    // handed over, its run ends, and a later pass returns the steer to the
                    // queue, or expires it, as below.
                    if reserved && steers_delivered && !start_handed {
                        continue;
                    }
                    let run_live = runs
                        .iter()
                        .any(|run| run.run_id == send.run_id && !run.terminal());
                    let stopped = !run_live
                        || (matches!(state, host::HostState::Idle | host::HostState::Ended)
                            && !reserved);
                    if stopped {
                        self.requeue_unlanded_steer(
                            session_ref,
                            send,
                            receipt.as_ref(),
                            &mut runs,
                            &mut changed_runs,
                            &mut events,
                            now,
                        )?;
                        changed_sends.push(index);
                        continue;
                    }
                    if state != host::HostState::Busy && !reserved {
                        continue;
                    }
                }
            }
            if send.delivery == "steer" && send.ordered.as_ref().is_some_and(|order| !order.staged)
            {
                if let Some(request) = send
                    .prompt
                    .as_deref()
                    .and_then(|prompt| self.delivery_request(&session, send, prompt))
                {
                    let host = self.host_for(&session)?.clone();
                    if host.steer_handoff() == host::SteerHandoff::Delivered {
                        // The host claims the delivery before its model loop sees it, so a
                        // steer requeued meanwhile (its run ended) is withdrawn, never
                        // handed. Once offered, it is not offered again.
                        let Some(handed) = self
                            .offer_delivery(
                                session_ref,
                                guard,
                                &session.key,
                                host.as_ref(),
                                request,
                                super::delivery::Offer::Unhanded,
                            )
                            .await?
                        else {
                            break;
                        };
                        if matches!(handed, Err(host::HandoverError::HostNotReady)) {
                            host_not_ready = true;
                        }
                        if handed.is_ok() {
                            if let Some(order) = send.ordered.as_mut() {
                                order.staged = true;
                            }
                            self.store
                                .write(session_ref, |tx| tx.put_send(&send.send_id, send))?;
                            changed_sends.push(index);
                        }
                        continue;
                    }
                    if let Ok(receipt) = self
                        .session_io(
                            session_ref,
                            guard,
                            self.host_for(&session)?.prepare_ids(&session.key, request),
                        )
                        .await?
                    {
                        if let Some(ids) = receipt.host_metadata {
                            let delivery=send.ordered.as_ref().and_then(|order| order.landed_as).map(|mode| serde_json::to_string(&cortexkit_role_llm_runner::delivery_order::EntryDelivery::new(mode)).expect("delivery JSON"));
                            self.store.write(session_ref, |tx| {
                                tx.bind_mid_owner(
                                    &ids.message_id.0,
                                    &send.run_id,
                                    delivery.as_deref(),
                                )
                            })?;
                            self.store.window_changed(session_ref);
                        }
                    }
                }
                continue;
            }
            // A host that stages steers lands an ordered steer joining this run before the
            // owner's input, so that input waits for the steer's row. A host that takes
            // steers as deliveries hands one over only once the run is running, so there
            // the owner's input goes first; waiting for the steer would hold both forever.
            if starting.as_ref().is_some_and(|(id, _)| id == &send.send_id)
                && self.host_for(&session)?.steer_handoff() == host::SteerHandoff::Staged
            {
                let pending: Vec<SendRecord> = self
                    .store
                    .read(session_ref, |tx| tx.live_sends_on(&session.lineage))?;
                let ledger = &self.receipts;
                let waiting = pending
                    .iter()
                    .filter(|pending| {
                        // A final unknown receipt must not hold the owner input
                        // while the native ledger still checks for late evidence.
                        let awaiting_step = pending
                            .delivered
                            .as_ref()
                            .is_none_or(|d| d.r#as == "pending");
                        pending.run_id == send.run_id
                            && pending.delivery == "steer"
                            && pending.ordered.is_some()
                            && awaiting_step
                    })
                    .any(|pending| {
                        !ledger
                            .record(&DeliveryId(pending.delivery_id.clone()))
                            .ok()
                            .flatten()
                            .is_some_and(|receipt| match receipt.state {
                                ReceiptState::NotSent { .. } => true,
                                // Assign the queued row's ordinal before posting
                                // the next owner input. Receipt reconciliation
                                // could otherwise record the later input first.
                                ReceiptState::Landed { .. } => {
                                    receipt.host_metadata.is_some_and(|ids| {
                                        self.store
                                            .snapshot(session_ref, |tx| {
                                                tx.message_assignment(&ids.message_id.0)
                                            })
                                            .ok()
                                            .flatten()
                                            .is_some()
                                    })
                                }
                                _ => false,
                            })
                    });
                if waiting {
                    continue;
                }
            }
            let receipt = self
                .receipts
                .record(&DeliveryId(send.delivery_id.clone()))?;
            let receipt = match receipt {
                Some(receipt) => receipt,
                None => {
                    // Accepted but never handed over: the runner died between its record
                    // and the handoff, or held it while the session's first history
                    // intake or a host drain ran. Do not hand over during a stop, or
                    // start a run before that intake or drain has finished.
                    let drain = self.host_drain_phase(&session);
                    if drain == Some(super::host_drain::Phase::Stopping)
                        || ((starts_held || drain.is_some())
                            && runs.iter().any(|run| {
                                run.run_id == send.run_id && run.send_id == send.send_id
                            }))
                    {
                        continue;
                    }
                    // The send starts a run of its own that hasn't started: what follows
                    // may hand it over again, or end it as never delivered.
                    let starts_pending = runs.iter().any(|run| {
                        run.run_id == send.run_id
                            && run.send_id == send.send_id
                            && run.state == "pending"
                    });
                    // Such a send whose host is not there now (a relaunched host that
                    // doesn't know the session yet, which the next pass relaunches again)
                    // waits as it is, never handed over: handing it to a host that can't
                    // take it would only fail. A session that has ended takes nothing more,
                    // and is settled below as before.
                    if starts_pending
                        && !holder_managed
                        && session.ended_reason.is_none()
                        && state == host::HostState::Ended
                    {
                        continue;
                    }
                    let mut tried = false;
                    if let Some(request) = send
                        .prompt
                        .as_deref()
                        .filter(|_| session.ended_reason.is_none())
                        .and_then(|p| self.delivery_request(&session, send, p))
                    {
                        if !Box::pin(self.run_start_preflight(session_ref, guard, &session, send))
                            .await
                            .map_err(|refusal| refusal.message)?
                        {
                            continue;
                        }
                        if starts_pending && send.route_decision_id.is_some() {
                            send.routing_checked = Some(send.delivery_id.clone());
                        }
                        if send.interrupt_target.is_some() {
                            if !Box::pin(self.settle_send_interrupt(
                                session_ref,
                                guard,
                                &session,
                                send,
                            ))
                            .await
                            .map_err(|refusal| refusal.message)?
                            {
                                break;
                            }
                            send.interrupt_target = None;
                        }
                        let Some(handed) = self
                            .offer_delivery(
                                session_ref,
                                guard,
                                &session.key,
                                self.host_for(&session)?.as_ref(),
                                request,
                                super::delivery::Offer::Unrecorded,
                            )
                            .await?
                        else {
                            break;
                        };
                        tried = true;
                        if matches!(handed, Err(host::HandoverError::HostNotReady)) {
                            host_not_ready = true;
                        }
                    }
                    match self
                        .receipts
                        .record(&DeliveryId(send.delivery_id.clone()))?
                    {
                        Some(receipt) => receipt,
                        // A host its holder keeps, and that isn't known to have ended,
                        // took nothing: the hand-over was refused before its ledger
                        // recorded the delivery, so the prompt is provably not lost. Such
                        // a host can't take it only until it knows the session again (a
                        // held Pi whose extension hasn't opened the session in this
                        // instance yet), and its runs end only from its own evidence.
                        // The send waits as it is, and a later observation hands it over.
                        None if holder_managed && state != host::HostState::Ended => continue,
                        // Every adapter records a delivery in the ledger before its first
                        // write toward the host, so a hand-over refused with no receipt
                        // provably left nothing outside the module. The send is handed
                        // over once more, under a new delivery id, by the next pass; when
                        // that is refused the same way, its run ends `error` and the send
                        // reads `not_delivered`, so its sender can send the words again.
                        // A send already handed over a second time for another reason
                        // (`redeliver_aborted`) gets no further hand-over: the bound is one.
                        None if tried && starts_pending && !holder_managed => {
                            if !send.redelivered {
                                let prompt = send
                                    .prompt
                                    .clone()
                                    .expect("a send handed over keeps its prompt");
                                let earlier = super::send::hand_over_again(send, prompt);
                                send.redelivered = true;
                                moved_uploads.push((earlier, send.delivery_id.clone()));
                                changed_sends.push(index);
                                tracing::info!(target: "runner", session = session_ref, send = %send.send_id,
                                    "a hand-over refused before it left the module is tried once more");
                                continue;
                            }
                            not_delivered(
                                send,
                                &mut runs,
                                cortexkit_role_llm_runner::send::REASON_HANDOVER_FAILED,
                                Some(HANDOVER_NOTHING_WRITTEN),
                                now,
                                &mut events,
                                &mut changed_runs,
                            );
                            retire.push(send.delivery_id.clone());
                            changed_sends.push(index);
                            tracing::warn!(target: "runner", session = session_ref, send = %send.send_id,
                                "a send's second hand-over was refused before it left the module too; it reads not_delivered");
                            continue;
                        }
                        None => {
                            send.delivered = Some(Delivered::new("unknown"));
                            changed_sends.push(index);
                            if let Some(run) = runs
                                .iter_mut()
                                .find(|run| run.run_id == send.run_id && !run.terminal())
                            {
                                run.state = "interrupted".into();
                                run.reason = Some(interrupted_reason(
                                    recovering,
                                    state,
                                    session.ended_reason.as_deref().unwrap_or("handoff_failed"),
                                ));
                                run.ended_at = Some(now);
                                changed_runs.insert(run.run_id.clone());
                                events.push(json!({"event":"run_ended", "run_id":run.run_id, "state":run.state, "reason":run.reason}));
                            }
                            continue;
                        }
                    }
                }
            };
            // Let tests stop or adopt the host after landing but before folding the receipt.
            #[cfg(test)]
            if self
                .hold_run_starts
                .load(std::sync::atomic::Ordering::SeqCst)
                && matches!(receipt.state, ReceiptState::Landed { .. })
                && runs.iter().any(|run| {
                    run.run_id == send.run_id
                        && run.send_id == send.send_id
                        && run.state == "pending"
                })
            {
                continue;
            }
            if send.prompt.take().is_some() {
                changed_sends.push(index);
            }
            // A queued send waits in the ledger while a turn runs; offer it again once
            // the host is idle, provided no other pass is still offering it.
            if receipt.state == ReceiptState::Accepted
                && (state == host::HostState::Idle
                    || (send.delivery == "steer"
                        && send.ordered.as_ref().is_some_and(|order| order.staged)))
            {
                if !Box::pin(self.run_start_preflight(session_ref, guard, &session, send))
                    .await
                    .map_err(|refusal| refusal.message)?
                {
                    continue;
                }
                if send.route_decision_id.is_some()
                    && runs.iter().any(|run| run.send_id == send.send_id)
                {
                    send.routing_checked = Some(send.delivery_id.clone());
                }
                let Some(handed) = self
                    .offer_delivery(
                        session_ref,
                        guard,
                        &session.key,
                        self.host_for(&session)?.as_ref(),
                        receipt.request.clone(),
                        super::delivery::Offer::Unhanded,
                    )
                    .await?
                else {
                    break;
                };
                if matches!(handed, Err(host::HandoverError::HostNotReady)) {
                    host_not_ready = true;
                }
            }
            let mut receipt = self
                .receipts
                .record(&DeliveryId(send.delivery_id.clone()))?
                .unwrap_or(receipt);
            if starting.as_ref().is_some_and(|(id, _)| id == &send.send_id) {
                start_handed = matches!(
                    receipt.state,
                    ReceiptState::HandedToHost | ReceiptState::Landed { .. }
                );
            }
            if let Some(ids) = &receipt.host_metadata {
                let delivery =
                    send.ordered
                        .as_ref()
                        .and_then(|order| order.landed_as)
                        .map(|mode| {
                            serde_json::to_string(
                                &cortexkit_role_llm_runner::delivery_order::EntryDelivery::new(
                                    mode,
                                ),
                            )
                            .expect("delivery JSON")
                        });
                if self.store.snapshot(session_ref, |tx| {
                    tx.needs_mid_owner(&ids.message_id.0, &send.run_id, delivery.as_deref())
                })? {
                    self.store.write(session_ref, |tx| {
                        if is_pi_promoted_steer(&session, send) {
                            // Another observer may have reserved this delivery for its
                            // successor while this pass was outside the session lock.
                            let current = tx.send::<SendRecord>(&send.send_id)?;
                            if !current.is_some_and(|current| {
                                current.run_id == send.run_id && current.delivery_id == send.delivery_id
                            }) || tx.keeps_pi_promotion_binding(&ids.message_id.0, &send.run_id)?
                            {
                                tracing::debug!(target: "runner", session = session_ref, send = %send.send_id, run = %send.run_id,
                                    mid = %ids.message_id.0, "discarded a stale Pi promotion receipt binding");
                                return Ok(());
                            }
                        }
                        tx.bind_mid_owner(&ids.message_id.0, &send.run_id, delivery.as_deref())
                    })?;
                }
            }
            if receipt.state == ReceiptState::Accepted && state == host::HostState::Ended {
                receipt = self
                    .ledger
                    .lock()
                    .map_err(|_| "ledger mutex poisoned")?
                    .transition(
                        &DeliveryId(send.delivery_id.clone()),
                        ReceiptState::NotSent {
                            reason: NotSentReason::RecheckUnavailable,
                        },
                        Timestamp(now),
                    )?;
            }
            let mut not_sent = matches!(receipt.state, ReceiptState::NotSent { .. });
            // A prompt this held host was handed before a module restart, neither landed
            // nor refused yet: its evidence is gathered only until the first complete read
            // of the host after reattach, or the bound after reattach, and then it settles
            // `outcome_unknown` unless the host showed it (`reattach_evidence`).
            let mut reattach_settled = false;
            if holder_managed
                && !not_sent
                && send.delivered.is_none()
                && matches!(
                    receipt.state,
                    ReceiptState::HandedToHost | ReceiptState::OutcomeUnknown
                )
            {
                // A host read now is one the module is attached to again.
                let read_host = matches!(state, host::HostState::Idle | host::HostState::Busy);
                if read_host {
                    self.reattach_evidence.attached(session_ref, now);
                }
                use super::reattach_evidence::Due;
                let due = self
                    .reattach_evidence
                    .due(session_ref, &send.delivery_id, now)
                    .filter(|due| read_host || *due != Due::AtRead);
                if let Some(due) = due {
                    let shown = if read_host && due != Due::CommitUnknown {
                        point_read = true;
                        self.reattach_shows(session_ref, guard, &session, &host.id, &receipt)
                            .await?
                    } else {
                        None
                    };
                    // Another pass can finish reading evidence while this one waits on
                    // the host. Once unknown, the window stays open until a send write.
                    let current_due =
                        self.reattach_evidence
                            .due(session_ref, &send.delivery_id, now);
                    let retry = current_due == Some(Due::CommitUnknown);
                    if retry
                        || current_due.is_some()
                            && (shown == Some(false) || (shown.is_none() && due == Due::Now))
                    {
                        receipt = self.settle_reattached_unknown(&send.delivery_id, now)?;
                        reattach_settled = receipt.state == ReceiptState::OutcomeUnknown;
                        if reattach_settled {
                            self.reattach_evidence
                                .keep_unknown(session_ref, &send.delivery_id);
                        } else {
                            self.reattach_evidence.close(session_ref, &send.delivery_id);
                        }
                        if !retry {
                            tracing::info!(target: "runner", session = session_ref, send = %send.send_id,
                                complete_read = shown.is_some(), settled = reattach_settled,
                                "a prompt handed to a held host before the restart showed no landing after reattach; its outcome is unknown and it is never handed again");
                        }
                    } else if shown == Some(true) {
                        self.reattach_evidence.close(session_ref, &send.delivery_id);
                    }
                }
            }
            if !not_sent && receipt.state == ReceiptState::OutcomeUnknown {
                // A host its holder keeps settles the delivery itself: a landing found in
                // its history, or its end proven by its holder (`held_ends`). No module
                // clock gives up on it while the host may still take the prompt, so such a
                // delivery has no reconcile deadline, except one handed before a restart,
                // which settles now once its evidence after reattach is in.
                let deadline = match send.reconcile_deadline_ms {
                    _ if holder_managed => reattach_settled.then_some(now),
                    Some(deadline) => Some(deadline),
                    None => {
                        let deadline = now.saturating_add(DELIVERY_RECONCILE_WAIT_MS);
                        send.reconcile_deadline_ms = Some(deadline);
                        changed_sends.push(index);
                        Some(deadline)
                    }
                };
                // A handed message the host never stored, once the host has ended, is a
                // send that didn't happen. Whether the host stored it is asked only when
                // the runner hasn't stored it, at most once per pass. No row the host
                // stores is taken as proof that the send landed: only OpenCode 1's rows
                // carried the ids that proof needed.
                let mut absent = false;
                if let Some(ids) = &receipt.host_metadata {
                    let stored = self.store.snapshot(session_ref, |tx| {
                        tx.entry_ordinal(&session.lineage, &ids.message_id.0)
                    })?;
                    if stored.is_none() && !point_read {
                        point_read = true;
                        if let Ok(row) = self
                            .session_io(
                                session_ref,
                                guard,
                                self.host_for(&session)?.message(
                                    &session.key,
                                    &host.id,
                                    &ids.message_id.0,
                                ),
                            )
                            .await?
                        {
                            absent = row.is_none();
                        }
                    }
                }
                let resolved = if (state == host::HostState::Ended || recovering)
                    && absent
                    // A host that still holds the prompt to run later (OpenCode 2's inbox)
                    // withdraws it first, so a send recorded as not sent never runs after
                    // all. Until it can, the send stays unresolved.
                    && self
                        .session_io_host(
                            session_ref,
                            guard,
                            self.host_for(&session)?.withdraw_unstored(
                                &session.key,
                                &host.id,
                                &receipt
                                    .host_metadata
                                    .as_ref()
                                    .expect("an absent message was looked up by id")
                                    .message_id
                                    .0,
                            ),
                        )
                        .await?
                        .inspect_err(|error| tracing::warn!(target: "runner", session = %session.session, %error, "a handed prompt the host never stored could not be withdrawn; its send stays unresolved"))
                        .is_ok()
                {
                    Some(ReceiptState::NotSent {
                        reason: NotSentReason::HostExitedBeforeLanding,
                    })
                } else {
                    None
                };
                {
                    // The native adapter can finish the handoff while the point read
                    // is in flight. Recheck under the ledger lock so reconciliation
                    // neither repeats a terminal transition nor replaces its evidence.
                    let mut ledger = self.ledger.lock().map_err(|_| "ledger mutex poisoned")?;
                    let current = ledger
                        .record(&DeliveryId(send.delivery_id.clone()))?
                        .ok_or("delivery receipt missing during reconciliation")?;
                    receipt = match resolved {
                        Some(resolved) if current.state == ReceiptState::OutcomeUnknown => ledger
                            .transition(
                            &DeliveryId(send.delivery_id.clone()),
                            resolved,
                            Timestamp(now),
                        )?,
                        _ => current,
                    };
                }
                not_sent = matches!(receipt.state, ReceiptState::NotSent { .. });
                if receipt.state == ReceiptState::OutcomeUnknown {
                    if deadline.is_some_and(|deadline| now >= deadline) {
                        if send.delivered.is_none() {
                            send.delivered = Some(Delivered::new("unknown"));
                            changed_sends.push(index);
                            events.push(json!({"event":"delivered", "send_id":send.send_id, "as":"unknown"}));
                        }
                        if let Some(run) = runs.iter_mut().find(|r| {
                            r.run_id == send.run_id
                                && r.send_id == send.send_id
                                && r.state == "pending"
                        }) {
                            run.state = "interrupted".into();
                            run.reason =
                                Some(interrupted_reason(recovering, state, "outcome_unknown"));
                            run.ended_at = Some(now);
                            changed_runs.insert(run.run_id.clone());
                            session.last_activity = now;
                            events.push(json!({"event":"run_ended", "run_id":run.run_id, "state":run.state, "reason":run.reason}));
                        }
                    }
                    continue;
                }
            }
            let permanent_refusal = receipt
                .run_error
                .as_ref()
                .filter(|_| {
                    matches!(
                        receipt.state,
                        ReceiptState::NotSent {
                            reason: NotSentReason::AdapterRefused { .. }
                        }
                    )
                })
                .map(|code| permanent_handover_error(code, receipt.run_error_detail.as_deref()));
            if let Some(error) = permanent_refusal
                .as_ref()
                .filter(|_| send.delivered.is_none())
                .and_then(|_| {
                    host_refused_error(
                        receipt.run_error.as_deref()?,
                        receipt.run_error_detail.as_deref(),
                    )
                })
            {
                let own_run = runs.iter().position(|run| {
                    run.run_id == send.run_id
                        && run.send_id == send.send_id
                        && run.state == "pending"
                });
                not_delivered(
                    send,
                    &mut runs,
                    cortexkit_role_llm_runner::send::REASON_HOST_REFUSED,
                    error.cause.as_deref(),
                    now,
                    &mut events,
                    &mut changed_runs,
                );
                if let Some(index) = own_run {
                    runs[index].error =
                        Some(serde_json::to_value(error).expect("run error is JSON"));
                }
                // Retirement shares the store write with the final send and run, so
                // recovery can never offer the refused words to another host.
                retire.push(send.delivery_id.clone());
                changed_sends.push(index);
                continue;
            }
            // Only a typed, understood no-forward proof permits another hand-over.
            // Receipts without this proof, and proofs with unknown causes, keep the
            // ordinary receipt outcome.
            if let Some(proof) = receipt.not_forwarded.as_ref().filter(|proof| {
                use thalamus_harness::ledger::not_forwarded_causes as causes;
                matches!(
                    receipt.state,
                    ReceiptState::NotSent {
                        reason: NotSentReason::AdapterRefused { .. }
                    }
                ) && matches!(
                    proof.cause.as_str(),
                    causes::HOST_UNREACHABLE
                        | causes::NOT_FORWARDED
                        | causes::BLOCKED
                        | causes::NOTHING_WRITTEN
                        | causes::NO_STDIN
                )
            }) {
                if permanent_refusal.is_none()
                    && session.ended_reason.is_none()
                    && send.delivered.is_none()
                    && runs.iter().any(|run| {
                        run.run_id == send.run_id
                            && run.send_id == send.send_id
                            && run.state == "pending"
                    })
                {
                    if proof.cause == thalamus_harness::ledger::not_forwarded_causes::BLOCKED
                        && (proof.blocked_by.is_none() || !receipt.blocker_resolved)
                    {
                        continue;
                    }
                    if !send.redelivered {
                        let earlier =
                            super::send::hand_over_again(send, receipt.request.text.clone());
                        send.redelivered = true;
                        moved_uploads.push((earlier, send.delivery_id.clone()));
                    } else {
                        not_delivered(
                            send,
                            &mut runs,
                            cortexkit_role_llm_runner::send::REASON_HANDOVER_FAILED,
                            Some(&proof.cause),
                            now,
                            &mut events,
                            &mut changed_runs,
                        );
                        retire.push(send.delivery_id.clone());
                    }
                    changed_sends.push(index);
                    continue;
                }
            }
            // A delivery its host provably never took, recorded so when its host was found
            // gone (the ledger still held it, never handed over; or the host stored nothing
            // of it and withdrew the prompt it held, so it can't run later), of a send that
            // starts its own run, not yet started, on a session that can run again: the send
            // stays queued for its first actual delivery, under a new delivery id, and its run
            // stays pending. The host that next takes the session gets it. The receipt's
            // reason is the proof, so a pass that reads it later, with the host back, decides
            // the same way.
            if matches!(
                receipt.state,
                ReceiptState::NotSent {
                    reason: NotSentReason::RecheckUnavailable
                        | NotSentReason::HostExitedBeforeLanding
                }
            ) && session.ended_reason.is_none()
                && send.delivered.is_none()
                && runs.iter().any(|run| {
                    run.run_id == send.run_id
                        && run.send_id == send.send_id
                        && run.state == "pending"
                })
            {
                let earlier = super::send::hand_over_again(send, receipt.request.text.clone());
                moved_uploads.push((earlier, send.delivery_id.clone()));
                if !changed_sends.contains(&index) {
                    changed_sends.push(index);
                }
                tracing::info!(target: "runner", session = session_ref, send = %send.send_id,
                    "a prompt its gone host never took stays queued for the next host");
                continue;
            }
            let landed_pi_promotion = is_pi_promoted_steer(&session, send)
                && matches!(receipt.state, ReceiptState::Landed { .. });
            if (!landed_pi_promotion
                || send.delivered.as_ref().is_some_and(|d| d.r#as == "unknown"))
                && send.reconcile_deadline_ms.take().is_some()
            {
                changed_sends.push(index);
            }
            if is_pi_promoted_steer(&session, send) && !landed_pi_promotion {
                tracing::debug!(target: "runner", session = session_ref, send = %send.send_id, run = %send.run_id,
                    run_state = ?runs.iter().find(|run| run.run_id == send.run_id).map(|run| run.state.as_str()),
                    host_state = ?state, native_receipt = ?receipt.state, decision = "native_receipt_not_landed",
                    "evaluated a Pi promotion reservation");
            }
            if matches!(receipt.state, ReceiptState::Landed { .. })
                && send.delivered.as_ref().is_some_and(|d| d.r#as == "unknown")
            {
                // A final role receipt stays final, but the native ledger must still
                // record late evidence without reopening the run that timed out.
                events.push(
                    json!({"event":"landed_late", "send_id":send.send_id, "run_id":send.run_id}),
                );
                continue;
            }
            let ordered_steer = send.ordered.is_some() && send.delivery == "steer";
            if session.harness == crate::pi_head::HARNESS
                && matches!(receipt.state, ReceiptState::Landed { .. })
            {
                use crate::pi_head::SteerReply;
                if let Some(order) = send.ordered.as_ref().filter(|order| order.promoted) {
                    if ordered_steer {
                        if send
                            .reconcile_deadline_ms
                            .is_some_and(|deadline| now >= deadline)
                        {
                            tracing::debug!(target: "runner", session = session_ref, send = %send.send_id,
                                run = %send.run_id, host_state = ?state, decision = "reservation_deadline_elapsed",
                                "evaluated a Pi promotion reservation");
                            send.reconcile_deadline_ms = None;
                            send.delivered = Some(Delivered::new("unknown"));
                            changed_sends.push(index);
                            events.push(json!({"event":"delivered", "send_id":send.send_id, "as":"unknown"}));
                            continue;
                        }
                        let mid = receipt
                            .host_metadata
                            .as_ref()
                            .map(|ids| ids.message_id.0.as_str());
                        let reply = if let Some(mid) = mid {
                            self.session_io(
                                session_ref,
                                guard,
                                crate::pi_head::promoted_steer_reply(session.content.as_ref(), mid),
                            )
                            .await
                            .inspect_err(|error| {
                                log_discarded_pi_promotions(
                                    session_ref,
                                    "read_promotion_journal",
                                    &pi_promotions,
                                );
                                if super::io_phase::stale(error) {
                                    self.schedule_pi_promotion_follow_up(session_ref);
                                }
                            })?
                        } else {
                            None
                        };
                        let log_decision = |decision| {
                            tracing::debug!(target: "runner", session = session_ref, send = %send.send_id,
                                run = %send.run_id, run_state = ?runs.iter().find(|run| run.run_id == send.run_id).map(|run| run.state.as_str()),
                                host_state = ?state, session_ended = session.ended_reason.is_some(), ?mid, ?reply,
                                decision, "evaluated a Pi promotion reservation");
                        };
                        if !matches!(reply, Some(SteerReply::WithText)) {
                            if !matches!(state, host::HostState::Idle | host::HostState::Ended) {
                                log_decision("wait_for_host_turn_end");
                                continue;
                            }
                            if state == host::HostState::Idle
                                && session.ended_reason.is_none()
                                && matches!(reply, Some(SteerReply::NoAnswer))
                            {
                                log_decision("reserve_with_original_run_end");
                                // Keep this proof while the pass finishes the old run.
                                // Leave later queued sends untouched until it commits.
                                pi_reservation = Some((
                                    index,
                                    mid.expect("journal evidence names a message").to_owned(),
                                ));
                                break;
                            }
                            log_decision(if state == host::HostState::Ended {
                                "unknown_host_ended"
                            } else if session.ended_reason.is_some() {
                                "unknown_session_ended"
                            } else if reply.is_none() {
                                "unknown_no_journal_proof"
                            } else {
                                "unknown_reply_without_text"
                            });
                            send.reconcile_deadline_ms = None;
                            send.delivered = Some(Delivered::new("unknown"));
                            changed_sends.push(index);
                            events.push(json!({"event":"delivered", "send_id":send.send_id, "as":"unknown"}));
                            continue;
                        }
                        log_decision("delivered_reply_has_text");
                        if send.reconcile_deadline_ms.take().is_some() {
                            changed_sends.push(index);
                        }
                    } else if order.pi_resume.is_some() {
                        tracing::debug!(target: "runner", session = session_ref, send = %send.send_id, run = %send.run_id,
                            decision = "reserved_turn_ended_before_request", "evaluated a Pi promotion reservation");
                        // The reserved run ended before Pi asked for its first request.
                        // Its older landed receipt does not prove this turn started.
                        send.delivered = Some(Delivered::new("unknown"));
                        changed_sends.push(index);
                        events.push(
                            json!({"event":"delivered", "send_id":send.send_id, "as":"unknown"}),
                        );
                        continue;
                    }
                }
            }
            if matches!(receipt.state, ReceiptState::Landed { .. }) && !ordered_steer {
                let assigned = match &receipt.host_metadata {
                    Some(ids) => self.store.snapshot(session_ref, |tx| {
                        Ok(tx.message_assignment(&ids.message_id.0)?.is_some())
                    })?,
                    None => false,
                };
                if !assigned {
                    continue;
                }
            }
            // OpenCode can write a steer's user row while a tool call is held.
            // A native HostHistory receipt proves the user-row write, not that a later
            // model step included it. The llm-runner contract (§9.7) waits for that step.
            // Ordered steers receive their final receipt from the shim's step input.
            if send.ordered.is_some()
                && send.delivery == "steer"
                && matches!(receipt.state, ReceiptState::Landed { .. })
                && !self.host_for(&session)?.landing_proves_step()
            {
                let ended = runs
                    .iter()
                    .find(|r| r.run_id == send.run_id)
                    .map(|run| run.terminal())
                    .or_else(|| {
                        self.store
                            .read(session_ref, |tx| tx.run_state::<RunRecord>(&send.run_id))
                            .ok()
                            .flatten()
                            .map(|run| run.terminal())
                    })
                    .unwrap_or(false);
                if ended {
                    // The native row exists, but its run ended without a committed
                    // model step carrying it. Keep the delivery result final as `unknown`.
                    send.delivered = Some(Delivered::new("unknown"));
                    changed_sends.push(index);
                    events
                        .push(json!({"event":"delivered", "send_id":send.send_id, "as":"unknown"}));
                }
                continue;
            }
            let starts_run = runs
                .iter()
                .any(|r| r.run_id == send.run_id && r.send_id == send.send_id);
            let message = receipt
                .host_metadata
                .as_ref()
                .map(|m| m.message_id.0.clone());
            if let Some(delivered) =
                delivered_for(send, starts_run, &receipt.state, message.as_deref())
            {
                send.delivered = Some(delivered.clone());
                if !changed_sends.contains(&index) {
                    changed_sends.push(index);
                }
                events.push(json!({"event": "delivered", "send_id": send.send_id, "as": delivered.r#as, "ref": delivered.r#ref}));
            }
            if let Some(run) = runs
                .iter_mut()
                .find(|r| r.run_id == send.run_id && r.send_id == send.send_id)
            {
                if run.state == "pending" {
                    match &receipt.state {
                        ReceiptState::Landed { .. } => {
                            run.state = "active".into();
                            run.start_message = message.clone();
                            run.started_at = Some(now);
                            // The run's stamp is fixed now, from the plan in effect as it
                            // starts.
                            run.rich_ui = super::rich_ui::for_start(&session);
                            // So is its cache policy: a refresh accepted since the send
                            // reaches this run, and none accepted from now on does.
                            run.cache = super::cache_policy::of_frozen(&session.frozen);
                            changed_runs.insert(run.run_id.clone());
                            events.push(super::rich_ui::run_started(
                                &run.run_id,
                                run.rich_ui.as_ref(),
                            ));
                        }
                        _ if not_sent => {
                            if let Some(error) = permanent_refusal {
                                run.state = "error".into();
                                run.error =
                                    Some(serde_json::to_value(error).expect("run error is JSON"));
                                run.reason = None;
                            } else {
                                run.state = "interrupted".into();
                                run.reason = Some(interrupted_reason(
                                    recovering,
                                    state,
                                    session.ended_reason.as_deref().unwrap_or("not_sent"),
                                ));
                            }
                            run.ended_at = Some(now);
                            changed_runs.insert(run.run_id.clone());
                            events.push(json!({"event": "run_ended", "run_id": run.run_id, "state": run.state, "reason": run.reason}));
                        }
                        _ => {}
                    }
                }
            }
        }
        // Run summaries are folded as batches append. Observation reads only each
        // open run's newest assistant and native user identity, not earlier bodies.
        // Each active run's newest reply is picked from the index here, and its body read
        // from the harness below, once the store's connection is released. Each body is
        // checked against the digest its index row took at intake, so it is the reply
        // this snapshot named.
        // On Claude Code, a run held to an output cap whose newest answer the cap cut ends
        // `completed` at the cap: Claude Code asks the model to go on with that answer,
        // which the gateway holds (`gateway::OUTPUT_LIMIT_REACHED`), and stops the turn.
        let cut_checked = session.harness == crate::claude_code::HARNESS
            && super::run_params::of_session(&session.frozen)
                .max_output_tokens
                .is_some();
        let (replies, entries, read, completed_steps, starts, latest_users, cut_runs, open_calls) =
            self.store.snapshot(session_ref, |tx| {
                let mut replies = Vec::new();
                let mut entries = Vec::new();
                let mut steps = BTreeMap::new();
                let mut starts = Vec::new();
                let mut latest_users = BTreeMap::new();
                let mut cut_runs = BTreeSet::new();
                for run in runs.iter().filter(|r| r.lineage == session.lineage) {
                    let Some(facts) = tx.run_facts(&session.lineage, &run.run_id)? else {
                        continue;
                    };
                    steps.insert(run.run_id.clone(), facts.completed_steps);
                    if cut_checked
                        && run.state == "active"
                        && super::read::normalized_finish(&session, &facts)
                            == Some(cortexkit_role_llm_runner::finish::Finish::Length)
                    {
                        cut_runs.insert(run.run_id.clone());
                    }
                    if let Some(start) = facts.start {
                        starts.push((run.run_id.clone(), start));
                    }
                    if run.state != "active" {
                        continue;
                    }
                    let mut latest_user =
                        tx.latest_native_user_mid(&session.lineage, &run.run_id)?;
                    if latest_user.is_none() && session.harness == crate::pi_head::HARNESS {
                        // The resumed turn uses the stored prompt without moving its index row.
                        latest_user = tx.pi_resume_of(run)?.map(|resume| resume.mid);
                    }
                    let asked = match &latest_user {
                        Some(mid) => tx.entry_ordinal(&session.lineage, mid)?,
                        None => None,
                    };
                    if let Some(mid) = latest_user {
                        latest_users.insert(run.run_id.clone(), mid);
                    }
                    if let Some(entry) =
                        tx.last_assistant_index_of_run(&session.lineage, &run.run_id)?
                    {
                        replies.push((run.run_id.clone(), asked));
                        entries.push(entry);
                    }
                }
                let read = tx.body_read(&mut entries)?;
                // The Claude Code calls each run started whose results aren't stored yet:
                // a run whose last allowed step made one ends at its step limit only once
                // that call's result is stored, or its turn is over (below).
                let open_calls = super::subscribe::open_anthropic_calls(tx)?;
                Ok((
                    replies,
                    entries,
                    read,
                    steps,
                    starts,
                    latest_users,
                    cut_runs,
                    open_calls,
                ))
            })?;
        let mut rows = Vec::new();
        let mut attribution = Vec::new();
        // Runs whose newest reply the harness can't serve right now. Nothing that reply
        // would show decides how such a run ends this pass: it waits for the harness, or
        // ends by what the host reports or by the idle backstop.
        let mut unreadable_runs = BTreeSet::new();
        for ((run_id, asked), entry) in replies.into_iter().zip(entries) {
            let ordinal = entry.ordinal;
            let filled = self
                .fill_bodies_unlocked(
                    session_ref,
                    guard,
                    vec![entry],
                    read.clone().map(|r| r.cached()),
                )
                .await?;
            let entry = match filled.map(|mut filled| filled.pop()) {
                Ok(Some(entry)) => entry,
                Ok(None) => continue,
                Err(error) => {
                    tracing::warn!(target: "runner", session = %session_ref, run = %run_id, %error, "a run's newest reply can't be read from the harness; the run's end waits for it");
                    unreadable_runs.insert(run_id);
                    continue;
                }
            };
            let mid = entry.mid;
            let mut parsed = super::read::parse_indexed(vec![(
                mid.clone(),
                serde_json::value::RawValue::from_string(entry.raw).expect("stored JSON"),
            )]);
            // A Pi entry links to the previous journal entry and an OpenCode 2 or Claude
            // Code row to nothing, not to the user message they answer. The answer follows
            // the run's newest user entry when it is numbered after it.
            if let (Some(row), Some(user)) = (parsed.first_mut(), latest_users.get(&run_id)) {
                let answer = (row.id == mid).then_some(ordinal);
                if matches!((answer, asked), (Some(answer), Some(asked)) if answer > asked) {
                    row.parent = Some(user.clone());
                }
            }
            rows.extend(parsed);
            attribution.push(Some(run_id));
        }
        let (rows, attribution) = (Some(rows), Some(attribution));
        let max_steps = super::run_params::of_session(&session.frozen).max_steps;
        let waiting = open_tools;
        let idle_stall_ms = self.idle_run_due(
            session_ref,
            &session,
            if waiting {
                host::HostState::Busy
            } else {
                state
            },
        );
        let mut idle_abandoned = false;
        // The open runs a held host has gone quiet on past the idle backstop's wait.
        let mut held_stalls: Vec<String> = Vec::new();
        // A run whose prompt was handed over but never stored, and which the idle host
        // says it refused (OpenCode 2 refuses a prompt whose agent or model it lacks before
        // storing it), never starts: it ends now with the host's error instead of waiting
        // as `pending` with later sends queued behind it.
        let mut refused_runs = BTreeMap::new();
        // A run whose prompt the idle host's own turn took and ended without asking the
        // model (`Host::ended_unsent`: Claude Code runs a line it takes for one of its
        // commands that way), by how that turn ended.
        let mut unsent_runs = BTreeMap::new();
        // The runs this pass ends with an error their host reported, rather than one the
        // runner made itself (a refused step, a failed relaunch): only such an error can
        // be the host's account of a request that failed for want of an account, which is
        // rebuilt from routing's answer below.
        let mut host_failed = BTreeSet::new();
        if state == host::HostState::Idle {
            for run in runs
                .iter()
                .filter(|r| r.lineage == session.lineage && r.state == "pending")
            {
                let Some(send) = sends.iter().find(|send| send.send_id == run.send_id) else {
                    continue;
                };
                let delivery = DeliveryId(send.delivery_id.clone());
                let Some(receipt) = self
                    .receipts
                    .record(&delivery)?
                    .filter(|receipt| receipt.state == ReceiptState::HandedToHost)
                else {
                    continue;
                };
                let Some(message) = receipt
                    .host_metadata
                    .as_ref()
                    .map(|ids| ids.message_id.0.clone())
                else {
                    // A prompt the host names no message for until a model request carries
                    // it: the host may still say its turn ended without one.
                    let ended = self
                        .session_io_host(
                            session_ref,
                            guard,
                            self.host_for(&session)?.ended_unsent(
                                &session.key,
                                &host.id,
                                &delivery,
                                &receipt.request.text,
                            ),
                        )
                        .await?;
                    if let Some(ending) = ended {
                        tracing::warn!(target: "runner", session = %session.session, run = %run.run_id, ?ending, "the host's turn ended without sending the run's prompt to the model; the run ends");
                        unsent_runs.insert(run.run_id.clone(), ending);
                    }
                    continue;
                };
                let since = receipt.updated_at.0;
                let refused = self
                    .session_io_host(
                        session_ref,
                        guard,
                        self.host_for(&session)?.refused_delivery(
                            &session.key,
                            &host.id,
                            &message,
                            since,
                        ),
                    )
                    .await?;
                if let Some(error) = refused {
                    tracing::warn!(target: "runner", session = %session.session, run = %run.run_id, %message, error = %error, "the host refused a run's prompt without storing it; the run ends with its error");
                    refused_runs.insert(run.run_id.clone(), super::read::host_error(&error));
                }
            }
        }
        for run in runs.iter_mut() {
            let Some(error) = refused_runs.remove(&run.run_id) else {
                continue;
            };
            host_failed.insert(run.run_id.clone());
            run.state = "error".to_owned();
            run.error = Some(serde_json::to_value(error).expect("run error is JSON"));
            run.ended_at = Some(now);
            changed_runs.insert(run.run_id.clone());
            session.last_activity = now;
            events.push(json!({"event": "run_ended", "run_id": run.run_id, "state": run.state}));
        }
        for run in runs.iter_mut() {
            let Some(ending) = unsent_runs.remove(&run.run_id) else {
                continue;
            };
            if matches!(ending, host::TurnEnding::Failed(_)) {
                host_failed.insert(run.run_id.clone());
            }
            let interruption = if matches!(ending, host::TurnEnding::HostExited) {
                HOST_EXITED
            } else {
                HOST_INTERRUPTED
            };
            let (terminal, error) = unsent_ending(ending);
            // A run its caller cancelled ends `cancelled`, as one whose turn started does.
            run.state = if run.cancel_requested {
                cortexkit_role_llm_runner::run::states::CANCELLED.to_owned()
            } else {
                terminal.to_owned()
            };
            run.error = error
                .filter(|_| !run.cancel_requested)
                .map(|error| serde_json::to_value(error).expect("run error is JSON"));
            if run.state == cortexkit_role_llm_runner::run::states::INTERRUPTED {
                run.reason = Some(interrupted_reason(
                    recovering,
                    state,
                    session.ended_reason.as_deref().unwrap_or(interruption),
                ));
            }
            run.ended_at = Some(now);
            changed_runs.insert(run.run_id.clone());
            session.last_activity = now;
            events.push(json!({"event": "run_ended", "run_id": run.run_id, "state": run.state}));
        }
        // How the host's own turn ended for each active run, from a host whose stored
        // messages don't say how a step ended but which reports each turn's end itself
        // (`Host::turn_ending`). Asked with every delivery the run's sends handed over:
        // the send that started it and its steers, read from their records, since a send
        // once delivered is no longer among the live ones. A host that answers from memory
        // (`Host::turn_endings_local`) is asked here, under the session's lock, and nothing
        // can change meanwhile. Any other host is waited on without the session's lock,
        // while this pass already holds the events it is about to write, so the wait
        // checks everything another pass could have written meanwhile (`session_io`, not
        // the host-only check): another pass may have recorded the same delivery and
        // started the same run, and this pass's copy must then be discarded, never
        // written a second time.
        let mut host_endings = BTreeMap::new();
        // The host is looked up only when a run is active, as before this question was
        // asked, so a pass with no active run never needs the session's host.
        let active = runs
            .iter()
            .any(|r| r.lineage == session.lineage && r.state == "active");
        let reports_endings = active && self.host_for(&session)?.reports_turn_endings();
        let retries_failed_replies = active && self.host_for(&session)?.retries_failed_replies();
        for run in runs
            .iter()
            .filter(|r| reports_endings && r.lineage == session.lineage && r.state == "active")
        {
            let mut deliveries = Vec::new();
            for send_id in std::iter::once(&run.send_id)
                .chain(&run.steers)
                .filter(|id| !id.is_empty())
            {
                let send: Option<SendRecord> =
                    self.store.read(session_ref, |tx| tx.send(send_id))?;
                if let Some(send) = send.filter(|send| !send.delivery_id.is_empty()) {
                    deliveries.push(DeliveryId(send.delivery_id));
                }
            }
            let latest_user = latest_users.get(&run.run_id).map(String::as_str);
            // A run a person started on a head has no send and so no delivery; a host that
            // tells a turn's end by the run's newest prompt is still asked about it.
            if deliveries.is_empty() && latest_user.is_none() {
                continue;
            }
            let asked = self.host_for(&session)?.clone();
            let ending = if asked.turn_endings_local() {
                asked.local_turn_ending(&session.key, &host.id, &deliveries, latest_user)
            } else {
                #[cfg(test)]
                super::tests_sweep_cost::count("turn ending host I/O", 1);
                self.session_io(
                    session_ref,
                    guard,
                    asked.turn_ending(&session.key, &host.id, &deliveries, latest_user),
                )
                .await?
            };
            if let Some(ending) = ending {
                host_endings.insert(run.run_id.clone(), ending);
            }
        }
        if let Some((index, _)) = &pi_reservation {
            host_endings
                .entry(sends[*index].run_id.clone())
                .or_insert(host::TurnEnding::Interrupted);
        }
        // Runs this pass ends because the host stopped them at their start for want of the
        // plan's tools, whose sends go to the host again as new runs (`redeliver_aborted`).
        let redelivers = self.host_for(&session)?.redelivers_aborted_start();
        let mut redeliver = Vec::new();
        for run in runs
            .iter_mut()
            .filter(|r| r.lineage == session.lineage && r.state == "active")
        {
            let mut runner_made = false;
            let ended = if state == host::HostState::Ended {
                Some((
                    if run.cancel_requested {
                        "cancelled"
                    } else {
                        "interrupted"
                    }
                    .to_owned(),
                    None,
                ))
            } else if let (Some(rows), Some(attribution)) = (&rows, &attribution) {
                // The run's newest reply couldn't be read, so `mine` lacks it: only an
                // ending that doesn't depend on what that reply says applies.
                let unreadable = unreadable_runs.contains(&run.run_id);
                let start = starts
                    .iter()
                    .find(|(id, _)| *id == run.run_id)
                    .map(|(_, i)| *i);
                let later_started =
                    start.is_some_and(|s| starts.iter().any(|(id, i)| *id != run.run_id && *i > s));
                let mine: Vec<&super::read::Row> = rows
                    .iter()
                    .zip(attribution)
                    .filter(|(_, a)| a.as_deref() == Some(run.run_id.as_str()))
                    .map(|(r, _)| r)
                    .collect();
                if max_steps.is_some_and(|max| {
                    completed_steps.get(&run.run_id).copied().unwrap_or(0) >= max
                }) && super::run_params::reached(Some(1), &mine)
                    && run.accepted_submits.is_empty()
                {
                    // The run's last allowed step asked for more: it ends here, before
                    // OpenCode sends another request, with that step's calls (blocked
                    // before execution) sealed in this same commit.
                    //
                    // Claude Code's answer is stored as soon as it is written, and the
                    // result of each call it made (which the module's gate refused unrun)
                    // comes in a later row, so a pass of the session file can come between
                    // the two. While such a result isn't stored and the host's turn isn't
                    // over, the run's end waits: the stored result finishes the call, as
                    // any call's result does, ahead of the end. Once the host reports the
                    // turn over, which it does only after reading the session file once
                    // more, or once the run has idled too long, the run ends anyway, and a
                    // call still waiting finishes with it, as the gate recorded refusing it
                    // (`subscribe::finish_calls_cut_at_step_limit`).
                    let waiting = open_calls
                        .get(&run.run_id)
                        .is_some_and(|calls| !calls.is_empty());
                    let no_ending =
                        !host_endings.contains_key(&run.run_id) && idle_stall_ms.is_none();
                    // A host that tries a continuation after receiving the refusals
                    // writes those results before its turn ends. Wait for that record.
                    let waiting_for_host = no_ending
                        && waits_for_limit_stop
                        && (state != host::HostState::Idle
                            || (limit_stop.is_some_and(|stop| stop.run_id == run.run_id)
                                && self
                                    .store
                                    .read(session_ref, |tx| {
                                        // The idle report can arrive before intake stores
                                        // the stopped attempt outside the run.
                                        tx.newest_entry_run(&session.lineage)
                                    })?
                                    .is_some_and(|run| run.is_some())));
                    if no_ending && (waiting || waiting_for_host) {
                        None
                    } else {
                        Some((
                            cortexkit_role_llm_runner::run::states::MAX_STEPS.to_owned(),
                            None,
                        ))
                    }
                } else if cut_runs.contains(&run.run_id)
                    && mine.last().is_some_and(|row| row.tool_calls.is_empty())
                {
                    Some(("completed".to_owned(), None))
                } else {
                    let reply_outcome = outcome(
                        &mine,
                        run.cancel_requested,
                        latest_users.get(&run.run_id).map(String::as_str),
                    );
                    // A host that retries a failed reply in the same turn may look idle
                    // between attempts, so a failed reply ends nothing by itself: the run
                    // waits for a later reply or the host's own word that the turn
                    // failed (`host_endings`). Stops, host exits and step refusals keep
                    // their own ending paths.
                    // Pi can stop during backoff without storing an aborted reply. Its
                    // abort report outranks the failure that led to the retry.
                    let pi_aborted = session.harness == crate::pi_head::HARNESS
                        && matches!(
                            host_endings.get(&run.run_id),
                            Some(host::TurnEnding::Interrupted)
                        );
                    let failed_reply_waits = (retries_failed_replies || pi_aborted)
                        && reply_outcome
                            .as_ref()
                            .is_some_and(|(state, _)| state == "error");
                    match reply_outcome.filter(|(outcome, _)| {
                        !failed_reply_waits
                            && !(outcome == "interrupted"
                                && matches!(
                                    host_endings.get(&run.run_id),
                                    Some(host::TurnEnding::Interrupted)
                                )
                                && refusal_error
                                    .as_ref()
                                    .is_some_and(|(id, _)| *id == run.run_id))
                    }) {
                        Some(found) if state == host::HostState::Idle || later_started => {
                            Some(found)
                        }
                        // A later run's start says only that this run's turn is over, not
                        // how it ended: a turn the host reports it failed ends with its
                        // error below, not `interrupted` as if the host had gone away.
                        None if later_started
                            && !failed_reply_waits
                            && !unreadable
                            && !host_endings.contains_key(&run.run_id) =>
                        {
                            Some(("interrupted".to_owned(), None))
                        }
                        // The run's last allowed step asked for no tool call, but OpenCode
                        // did not record it as a final answer (a provider-reported
                        // `unknown`, say) and will start another step. The run completes
                        // here, with the finished step as its answer, before the next
                        // step is sent.
                        None if max_steps.is_some_and(|max| {
                            completed_steps.get(&run.run_id).copied().unwrap_or(0) >= max
                        }) && super::run_params::answered_at_limit(Some(1), &mine) =>
                        {
                            Some(("completed".to_owned(), None))
                        }
                        // The host refused the run's prompt before any model step: it
                        // wrote no answer, so the run ends now with the host's error rather
                        // than waiting for the idle backstop.
                        None if mine.is_empty()
                            && !unreadable
                            && refused.as_ref().is_some_and(|(parent, _)| {
                                latest_users.get(&run.run_id) == Some(parent)
                            }) =>
                        {
                            Some((
                                "error".to_owned(),
                                refused
                                    .as_ref()
                                    .map(|(_, error)| super::read::host_error(error)),
                            ))
                        }
                        // The shim refused the model step and the host went idle, or
                        // reported that the turn failed, without an answer: the run ends
                        // with the refusal, by code, rather than with the host's report of
                        // the failure the refusal caused.
                        None if (state == host::HostState::Idle
                            || matches!(
                                host_endings.get(&run.run_id),
                                Some(host::TurnEnding::Failed(_) | host::TurnEnding::Interrupted)
                            ))
                            && refusal_error
                                .as_ref()
                                .is_some_and(|(run_id, _)| *run_id == run.run_id) =>
                        {
                            refusal_reported = true;
                            runner_made = true;
                            Some((
                                "error".to_owned(),
                                refusal_error.as_ref().map(|(_, error)| error.clone()),
                            ))
                        }
                        // The host reported how the run's turn ended: that wins over a
                        // later run's start (above) and the idle backstop (below), which
                        // only infer that the turn is over.
                        None if host_endings.contains_key(&run.run_id) => {
                            Some(match &host_endings[&run.run_id] {
                                host::TurnEnding::Completed => ("completed".to_owned(), None),
                                host::TurnEnding::Interrupted | host::TurnEnding::HostExited => {
                                    ("interrupted".to_owned(), None)
                                }
                                host::TurnEnding::Failed(error) => {
                                    ("error".to_owned(), Some(error.as_ref().clone()))
                                }
                            })
                        }
                        None if failed_reply_waits => None,
                        None if recovering
                            && !unreadable
                            && state == host::HostState::Idle
                            && active_before.contains(&run.run_id) =>
                        {
                            Some(("interrupted".to_owned(), None))
                        }
                        None if idle_stall_ms.is_some() && !holder_managed => {
                            idle_abandoned = true;
                            run.end_detail = Some(
                                json!({"cause":"idle_backstop", "stall_ms":idle_stall_ms.unwrap()}),
                            );
                            Some(("interrupted".to_owned(), None))
                        }
                        // A host its holder keeps ends its runs only from its own evidence:
                        // a run it has gone quiet on stays open, named on health until the
                        // host reports the turn's end or its holder reports the host's.
                        None if idle_stall_ms.is_some() => {
                            held_stalls.push(run.run_id.clone());
                            None
                        }
                        _ => None,
                    }
                }
            } else {
                None
            };
            // A run whose step was refused for want of a compaction view ends with that
            // refusal, whatever the host made of the refused step.
            let ended = match ended {
                Some(_)
                    if refusal_error.as_ref().is_some_and(|(run_id, error)| {
                        *run_id == run.run_id
                            && error.provider_code == super::steps::COMPACTION_UNAVAILABLE
                    }) =>
                {
                    refusal_reported = true;
                    runner_made = true;
                    Some((
                        "error".to_owned(),
                        refusal_error.as_ref().map(|(_, error)| error.clone()),
                    ))
                }
                ended => ended,
            };
            // A run stopped at its start because a required change couldn't be installed
            // ends `error` with `host_relaunch_failed`, whatever the host reported. An abort
            // that names its run ends only that run; one that names none ends the next run
            // to end.
            let aimed = session
                .change
                .relaunch_abort_run
                .as_ref()
                .is_none_or(|target| *target == run.run_id);
            let ended = match ended {
                Some(_) if aimed && session.change.relaunch_abort.is_some() => {
                    let reason = session.change.relaunch_abort.take().unwrap_or_default();
                    session.change.relaunch_abort_run = None;
                    let class =
                        cortexkit_role_llm_runner::errors::run_error_classes::HOST_RELAUNCH_FAILED;
                    if redelivers && !run.cancel_requested {
                        redeliver.push((run.run_id.clone(), run.send_id.clone()));
                    }
                    runner_made = true;
                    Some((
                        "error".to_owned(),
                        Some(cortexkit_role_llm_runner::run::RunError::new(
                            class, reason, class,
                        )),
                    ))
                }
                ended => ended,
            };
            if let Some((terminal, error)) = ended {
                if limit_stop.is_some_and(|stop| stop.run_id == run.run_id) {
                    refusal_reported = true;
                }
                // A run a caller cancelled ends `cancelled` even when the host reports
                // the abort as a failure; one that completed first stays completed.
                let terminal = if run.cancel_requested && terminal != "completed" {
                    "cancelled".to_owned()
                } else {
                    terminal
                };
                run.state = terminal;
                if run.state == "interrupted" {
                    let fallback = if matches!(
                        host_endings.get(&run.run_id),
                        Some(host::TurnEnding::Interrupted)
                    ) {
                        HOST_INTERRUPTED
                    } else {
                        HOST_EXITED
                    };
                    run.reason = Some(interrupted_reason(
                        recovering,
                        state,
                        session.ended_reason.as_deref().unwrap_or(fallback),
                    ));
                }
                run.error = self
                    .cut_native_error(session_ref, &session.lineage, run, error)?
                    .map(|e| serde_json::to_value(e).expect("run error is JSON"));
                if run.state == "error" && run.error.is_some() && !runner_made {
                    host_failed.insert(run.run_id.clone());
                }
                run.ended_at = Some(now);
                if run.has_journal_submits() {
                    let attempts = self
                        .read_journal_submits(session_ref, &session, run, guard)
                        .await?;
                    run.finish_journal_submits(attempts);
                } else if let Some(frozen) = &run.structured_request {
                    let text = rows
                        .as_ref()
                        .zip(attribution.as_ref())
                        .and_then(|(rows, owners)| {
                            rows.iter()
                                .zip(owners)
                                .rev()
                                .find(|(row, owner)| {
                                    owner.as_deref() == Some(run.run_id.as_str())
                                        && row.role == "assistant"
                                        && row.error.is_none()
                                })
                                .map(|(row, _)| {
                                    cortexkit_role_llm_runner::run::join_text_parts(&row.text)
                                })
                        })
                        .unwrap_or_default();
                    let produced = if run.state == "completed"
                        && frozen.mode
                            == cortexkit_role_llm_runner::structured_output::Mode::FinalText
                    {
                        super::structured::Produced::FinalText(&text)
                    } else {
                        super::structured::Produced::Nothing
                    };
                    run.structured_output = Some(
                        serde_json::to_value(frozen.result(produced, vec![]))
                            .expect("structured result is JSON"),
                    );
                }
                changed_runs.insert(run.run_id.clone());
                session.last_activity = now;
                let mut event =
                    json!({"event": "run_ended", "run_id": run.run_id, "state": run.state});
                if let Some(detail) = &run.end_detail {
                    event["detail"] = detail.clone();
                }
                events.push(event);
            }
        }
        // A pass may have released the session lock for host I/O while the updater began
        // stopping. Leave the affected runs for the holder's proven exit to settle.
        if self.host_drain_phase(&session) == Some(super::host_drain::Phase::Stopping) {
            return Ok(host::HostState::Unknown);
        }
        // A run that ended on its host's error after routing kept its request from being
        // sent, or after its account reached its usage limit, with nothing of the run
        // answered since: callers branch on the error's code, and the host's error only
        // says that a request failed (a gateway's 400, a plugin's own text), which reads
        // as a failed piece of work. The llm-runner contract has a runner that chooses an
        // account per model request say instead what routing answered, so the caller
        // holds the work for the account and continues it later, or knows that waiting
        // won't help. Routing still hears the run's end read from the host's error
        // (`Tx::end_for_routing`), so what it is told doesn't change.
        let mut host_errors = BTreeMap::new();
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if let Some(relay) = relay.filter(|_| !host_failed.is_empty()) {
            for run in runs
                .iter_mut()
                .filter(|run| run.state == "error" && host_failed.contains(&run.run_id))
            {
                let Some(event) = relay.account_wait(session_ref, &run.run_id) else {
                    continue;
                };
                let Some(host_error) = run.error.take() else {
                    continue;
                };
                let built = event.run_error();
                run.error = Some(serde_json::to_value(&built).expect("run error is JSON"));
                tracing::info!(target: "runner", session = session_ref, run = %run.run_id,
                    provider_code = %built.provider_code, routing_code = ?built.routing_code,
                    host_error_code = host_error["provider_code"].as_str().unwrap_or("unknown"),
                    host_error_class = host_error["class"].as_str().unwrap_or("unknown"),
                    "the run ended for want of an account; its error says so by routing's answer in place of the host's");
                host_errors.insert(run.run_id.clone(), host_error);
            }
        }
        // An abort aimed at a run that is no longer starting or running (it ended some
        // other way, its prompt never sent, say) has no run left to stop.
        if let Some(target) = &session.change.relaunch_abort_run {
            if !runs
                .iter()
                .any(|run| run.run_id == *target && !run.terminal())
            {
                session.change.relaunch_abort = None;
                session.change.relaunch_abort_run = None;
            }
        }
        if idle_abandoned && !session.head {
            // Commit the ended run and parked session together before host shutdown
            // releases the mutation lock, so queued proofs cannot change the answer.
            // A head keeps its host: a person may be attached to it, and its next turn
            // must not wait on a relaunch.
            session.parked = true;
            self.forget_host_activity(session_ref);
        }
        self.note_held_stalls(session_ref, held_stalls, idle_stall_ms);
        // No host reports held calls any more. A run record an older build stored with
        // some still carries them; clear them so its status stops showing them.
        for run in runs
            .iter_mut()
            .filter(|r| r.lineage == session.lineage && !r.held_calls.is_empty())
        {
            run.held_calls.clear();
            changed_runs.insert(run.run_id.clone());
            events.push(json!({"event":"run_status", "run_id":run.run_id, "state":run.state}));
        }
        let mut deferred_pi_promotion = false;
        for (index, send) in sends.iter_mut().enumerate() {
            if send.delivery != "steer"
                || send.ordered.is_none()
                || send.delivered.as_ref().is_some_and(|d| d.r#as != "pending")
                || !runs
                    .iter()
                    .any(|run| run.run_id == send.run_id && run.terminal())
            {
                continue;
            }
            let landed = self
                .receipts
                .record(&DeliveryId(send.delivery_id.clone()))?
                .is_some_and(|receipt| matches!(receipt.state, ReceiptState::Landed { .. }));
            if landed {
                if is_pi_promoted_steer(&session, send) {
                    // The dedicated check owns the receipt, even when the run ended
                    // after the first send loop. It can commit its reservation below.
                    if pi_reservation
                        .as_ref()
                        .is_none_or(|(reserved, _)| *reserved != index)
                        && defer_pi_promotion(
                            session_ref,
                            send,
                            now,
                            if state == host::HostState::Idle {
                                "need_journal_proof_for_late_landing"
                            } else {
                                "need_idle_host_state"
                            },
                        )
                    {
                        changed_sends.push(index);
                        deferred_pi_promotion = true;
                    }
                    continue;
                }
                send.delivered = Some(Delivered::new("unknown"));
                changed_sends.push(index);
                events.push(json!({"event":"delivered","send_id":send.send_id,"as":"unknown"}));
            }
        }
        // A run its host stopped at the start, before any model request reached the
        // provider, because its process didn't offer the plan's tools: its send goes to the
        // host again as a new run, which the host starts on a process that offers them.
        // The stopped run's rows stay as stored. A send goes again only once: a run it
        // started that way and that is stopped the same way ends there.
        for (aborted, send_id) in redeliver {
            let index = match sends.iter().position(|send| send.send_id == send_id) {
                Some(index) => index,
                None => {
                    let Some(send) = self
                        .store
                        .read(session_ref, |tx| tx.send::<SendRecord>(&send_id))?
                    else {
                        continue;
                    };
                    sends.push(send);
                    sends.len() - 1
                }
            };
            let send = &mut sends[index];
            if send.state != SendState::Accepted || send.lineage != session.lineage {
                continue;
            }
            if send.redelivered {
                tracing::warn!(target: "runner", session = session_ref, run = %aborted, send = %send.send_id,
                    "a run delivered again was stopped at its start again for want of the plan's tools; its send is not delivered again");
                continue;
            }
            let Some(prompt) = self
                .receipts
                .record(&DeliveryId(send.delivery_id.clone()))?
                .map(|receipt| receipt.request.text)
            else {
                continue;
            };
            let earlier = super::send::redeliver_aborted(send, session_ref, prompt);
            moved_uploads.push((earlier, send.delivery_id.clone()));
            runs.push(RunRecord {
                held_calls: Vec::new(),
                restart: None,
                tag_rendered: session.render_tags,
                directives: send.directives.clone().unwrap_or_default(),
                run_id: send.run_id.clone(),
                lineage: session.lineage.clone(),
                send_id: send.send_id.clone(),
                state: "pending".into(),
                reason: None,
                error: None,
                end_detail: None,
                context_ceiling: None,
                calls: vec![],
                call_cursors: BTreeMap::new(),
                calls_lineage_changed: false,
                start_message: None,
                steers: vec![],
                cancel_requested: false,
                started_at: None,
                ended_at: None,
                structured_output: None,
                structured_request: None,
                accepted_submits: Vec::new(),
                // Provisional, as for a send's run: landing fixes them from the plan in
                // effect as the run starts.
                rich_ui: super::rich_ui::for_start(&session),
                route_decision_id: send.route_decision_id.clone(),
                model: send.model.clone(),
                effort_change_cache: None,
                cache: super::cache_policy::of_frozen(&session.frozen),
            });
            changed_runs.insert(send.run_id.clone());
            if !changed_sends.contains(&index) {
                changed_sends.push(index);
            }
            tracing::info!(target: "runner", session = session_ref, run = %aborted, send = %send.send_id,
                next = %send.run_id, "a run stopped at its start is delivered again as a new run");
            events.push(
                json!({"event": "send_requeued", "send_id": send.send_id, "run_id": aborted}),
            );
        }
        ends_before_starts(&mut events);
        #[cfg(feature = "runner-crash-hooks")]
        let terminal_written = events.iter().any(|e| e["event"] == "run_ended");
        // Outside relaunch, observation changes only activity, parking, and the two
        // relaunch-abort fields before the write. Don't serialize the rest of the
        // record twice just to decide whether an otherwise quiet pass needs to write.
        #[cfg(test)]
        let compare = super::tests_sweep_cost::work("observe session change comparison");
        let changed = !changed_sends.is_empty()
            || !changed_runs.is_empty()
            || !events.is_empty()
            || pi_reservation.is_some()
            || refusal_stale
            || observation_record_changed(&original, &session, relaunched);
        #[cfg(test)]
        drop(compare);
        // The runs ending at their step limit with a Claude Code call still waiting for its
        // result, and what the host's gate recorded when it refused those calls.
        let cut_at_limit: Vec<String> = runs
            .iter()
            .filter(|run| {
                changed_runs.contains(&run.run_id)
                    && run.state == cortexkit_role_llm_runner::run::states::MAX_STEPS
                    && open_calls.contains_key(&run.run_id)
            })
            .map(|run| run.run_id.clone())
            .collect();
        let refusals = if cut_at_limit.is_empty() {
            std::collections::HashMap::new()
        } else {
            self.host_for(&session)?
                .step_limit_refusals(&session.key, &host.id)
        };
        // The newest run this pass ends on a model provider's length refusal, with the
        // request's size the provider stated: once the pass is written, the session's
        // compaction provider is asked for a smaller view (`Runner::length_refused`).
        let length_refused = {
            let ended: BTreeSet<&str> = events
                .iter()
                .filter(|event| event["event"] == "run_ended")
                .filter_map(|event| event["run_id"].as_str())
                .collect();
            runs.iter()
                .rev()
                .filter(|run| run.state == "error" && ended.contains(run.run_id.as_str()))
                .find_map(|run| super::compaction::length_refusal_of(run.error.as_ref()))
        };
        let no_surface_start = events
            .iter()
            .find(|event| event["event"] == "run_started")
            .and_then(|event| event["run_id"].as_str())
            .map(str::to_owned);
        let no_surface_generation = session
            .change
            .pending
            .as_ref()
            .map(|pending| pending.generation);
        let mut reserved_pi_promotion = false;
        if changed {
            let mut declared_before = Some(billing::declared_part(&original));
            // Held while the write below retires deliveries in the ledger, which keeps its
            // receipts in the same store: taken first, as every ledger change takes it before
            // the store's writer.
            let ledger = if retire.is_empty() {
                None
            } else {
                Some(self.ledger.lock().map_err(|_| "ledger mutex poisoned")?)
            };
            let mut retired = Vec::new();
            #[cfg(test)]
            let write = super::tests_sweep_cost::work("observe write transaction");
            let written = self.store.write(session_ref, |tx| {
                // A run changed under this pass: everything it concluded, the endings and
                // events below included, comes from runs that are no longer the stored
                // ones. Writing them would end a run a second time, or put this pass's
                // older copy over a cancel or a handed-back call. Nothing is written; the
                // next pass reads the runs as they are.
                if tx.live_run_rows()? != stored_runs {
                    return Ok(false);
                }
                // Retraction of a runner-held send need not change a run or the window.
                // A pass that released the session lock must not write that send back.
                for index in &changed_sends {
                    if tx.send::<SendRecord>(&sends[*index].send_id)?
                        .is_some_and(|stored| stored.state == SendState::Retracted)
                    {
                        return Ok(false);
                    }
                }
                // A send ends as never delivered only in the write that makes its delivery
                // unable to reach a host. One the ledger meanwhile shows handed to a host
                // (another pass handed it while this one waited on the host) is not ended:
                // nothing is written, and the next pass reads the delivery as it is.
                for id in &retire {
                    if tx.delivery_receipt(id)?.is_some_and(|receipt| {
                        !matches!(
                            receipt.state,
                            ReceiptState::Accepted | ReceiptState::NotSent { .. }
                        )
                    }) {
                        tracing::info!(target: "runner", session = session_ref, delivery = %id,
                            "a delivery this pass found never handed over was handed meanwhile; its send is read again");
                        return Ok(false);
                    }
                }
                if let Some(ledger) = &ledger {
                    for id in &retire {
                        if let store::Retired::Now(notice) =
                            tx.retire_unhanded(ledger, id, now)?
                        {
                            retired.push(notice);
                        }
                    }
                }
                if let Some(stored) = tx.session::<SessionRecord>()? {
                    declared_before = Some(billing::declared_part(&stored));
                    carry_concurrent_writes(&original, &stored, &mut session);
                }
                if events.iter().any(|event| event["event"] == "run_started") {
                    super::rich_ui::promote(&mut session);
                    for event in events
                        .iter_mut()
                        .filter(|event| event["event"] == "run_started")
                    {
                        let run_id = event["run_id"].as_str().expect("run start names a run");
                        if let Some(run) = runs.iter_mut().find(|run| run.run_id == run_id) {
                            run.rich_ui = super::rich_ui::of_frozen(&session.frozen);
                            *event = super::rich_ui::run_started(&run.run_id, run.rich_ui.as_ref());
                        }
                    }
                }
                tx.put_session(&session, now)?;
                for index in &changed_sends {
                    tx.put_send(&sends[*index].send_id, &sends[*index])?;
                }
                for (from, to) in &moved_uploads {
                    tx.copy_send_uploads(from, to)?;
                }
                for run in runs.iter().filter(|r| changed_runs.contains(&r.run_id)) {
                    tx.put_run_state(&run.run_id, run)?;
                    if let Some(error) = host_errors.get(&run.run_id) {
                        tx.end_for_routing(&run.run_id, error.clone());
                    }
                }
                // Consume only the refusal this pass read, atomically with the run's
                // end. A newer refusal recorded during host I/O belongs to a later pass.
                if (refusal_reported || refusal_stale) && tx.step_refusal()? == refusal {
                    tx.set_step_refusal(None, now)?;
                }
                // Each call such a run leaves waiting finishes ahead of the run's end.
                for run in &cut_at_limit {
                    super::subscribe::finish_calls_cut_at_step_limit(tx, run, &refusals)?;
                }
                for event in events {
                    tx.event(event);
                }
                if let Some((index, mid)) = &pi_reservation {
                    let send = &sends[*index];
                    // Write the successor after the original run's end, but in the
                    // same transaction. No observer can settle the send in between.
                    let host_available = !session.parked && session.ended_reason.is_none();
                    reserved_pi_promotion = host_available
                        && Self::reserve_pi_promotion_in(tx, session_ref, &session, send, mid)?;
                    if !reserved_pi_promotion {
                        if let Some(mut pending) = tx.send::<SendRecord>(&send.send_id)?.filter(|pending| {
                            pending.state == SendState::Accepted
                                && pending.delivery_id == send.delivery_id && pending.run_id == send.run_id
                                && pending.delivered.as_ref().is_none_or(|d| d.r#as == "pending")
                                && is_pi_promoted_steer(&session, pending)
                        }) {
                            let missing = if host_available { "need_original_run_end" } else { "need_current_pi_host" };
                            if defer_pi_promotion(session_ref, &mut pending, now, missing) {
                                tx.put_send(&pending.send_id, &pending)?;
                                deferred_pi_promotion = true;
                            }
                        }
                    }
                }
                Ok(true)
            })?;
            #[cfg(test)]
            drop(write);
            drop(ledger);
            if !written {
                log_discarded_pi_promotions(session_ref, "commit_observation", &pi_promotions);
                if has_pi_promotion {
                    self.schedule_pi_promotion_follow_up(session_ref);
                }
                return Err(runs_changed(session_ref));
            }
            if reserved_pi_promotion {
                self.store.window_changed(session_ref);
                tracing::debug!(target: "runner", session = session_ref, "reserved a Pi promotion in the run-ending observation");
            }
            if reserved_pi_promotion || deferred_pi_promotion {
                self.schedule_pi_promotion_follow_up(session_ref);
            }
            if holder_managed {
                for send in changed_sends.iter().map(|index| &sends[*index]) {
                    if send.delivered.is_some() {
                        self.reattach_evidence.close(session_ref, &send.delivery_id);
                    }
                }
            }
            if let Some(request_tokens) = length_refused {
                self.length_refused(session_ref, request_tokens);
            }
            for notice in retired {
                notice.publish();
            }
            self.publish_billing_change(declared_before, &session)?;
        }
        if changed {
            if let Some(run_id) = no_surface_start {
                // The model input is unchanged, so a crash between these two writes
                // can safely leave the generation pending until the next run starts.
                self.apply_no_surface_at_start(session_ref, no_surface_generation, Some(run_id))
                    .await
                    .map_err(|error| error.message)?;
            }
        }
        let stop_host = idle_abandoned && !session.head;
        if state == host::HostState::Idle
            && !reserved_pi_promotion
            && !deferred_pi_promotion
            && !runs.iter().any(|run| run.state == "active")
        {
            self.session_io(
                session_ref,
                guard,
                self.host_for(&session)?
                    .resume_untaken_steers(&session.key, &host.id),
            )
            .await?;
        }
        if stop_host {
            self.session_io(
                session_ref,
                guard,
                self.host_for(&session)?.stop(&session.key, &host.id),
            )
            .await??;
        }
        for run in runs
            .iter()
            .filter(|r| changed_runs.contains(&r.run_id) && r.end_detail.is_some())
        {
            tracing::warn!(target: "runner", session = session_ref, run = %run.run_id,
                cause = "idle_backstop", stall_ms = idle_stall_ms.unwrap_or(0), host_stopped = stop_host,
                "idle host abandoned its run");
        }
        // This transaction is where ingested host rows become durable: a tool call's
        // result (on its finished row) and a run's terminal state. The runner observes
        // the host, so one transaction can carry both when the host finished quickly.
        #[cfg(feature = "runner-crash-hooks")]
        {
            if terminal_written {
                super::crash_hook::reached(cortexkit_role_llm_runner::points::TERMINAL);
            }
        }
        // Record after the observation's writes, so its earlier send snapshot cannot
        // overwrite the deadline or revive a send retired by the host-wait write.
        if host_not_ready {
            self.host_waiting(session_ref, Some("loader_unavailable"))?;
        }
        Ok(if reserved_pi_promotion {
            host::HostState::Busy
        } else {
            state
        })
    }

    /// One tick of the watcher: refresh the sessions with work outstanding, and expire or
    /// finish deleting the ones past their retention.
    ///
    /// Nearly every stored session has ended or sits idle, so a tick doesn't visit them
    /// all ([`super::SweepSets`]). It visits the sessions written since their last visit,
    /// the ones whose last visit found work outstanding, the ones whose next timed duty
    /// has come, and a share of the backstop pass, which visits every session once per
    /// [`SWEEP_PASS`] to catch anything the others missed. The first sweep after a start
    /// visits every session at once.
    pub async fn sweep(&self) {
        #[cfg(feature = "test-support")]
        let clock = super::retention::TestClockRequest::path();
        #[cfg(feature = "test-support")]
        let advance = clock
            .as_deref()
            .and_then(super::retention::TestClockRequest::pending);
        if let Err(error) = self.store.scrub_landed_receipt_text() {
            tracing::warn!(target: "runner", %error, "landed receipt text conversion will retry on the next sweep");
        }
        if let Err(error) = self.recover_pending().await {
            tracing::warn!(target: "runner", reason = "recovery_scan_failed", error = %error, "session recovery scan will retry from the watcher");
        }
        // Every tick: it reads only the fork records, which are few (a fork's go an hour
        // after it finishes), and it polls what decides a fork's end and its child's
        // deletion, a fork's own deadline, Astrocyte's read watermark and the backoff
        // after a failed delete, none of which writes anything a tick could wait for.
        self.reconcile_fork_bases();
        self.fork_retention().await;
        // Every tick: it checks one in-memory set and reads nothing while it is empty.
        self.delete_changed_lines_later();
        let started = tokio::time::Instant::now();
        let starts_pass = self
            .sweep_sets
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .pass_ends
            .is_none_or(|ends| started >= ends);
        // Each session to visit, and whether the full list of sessions named it.
        let mut visits: BTreeMap<String, bool> = BTreeMap::new();
        if starts_pass {
            let Ok(refs) = self.store.session_refs() else {
                return;
            };
            if let Err(error) = self.store.prune_deleted_calls(self.now()) {
                tracing::warn!(target: "runner", %error, "deleted call identities will be pruned on the next retention pass");
            }
            // Writes that change what billing declares publish at once
            // (`publish_billing_change`), and so do expiry's cleanup and a fork's
            // deletion; each pass publishes again for a write site that missed it.
            if let Err(error) = self.publish_billing(None) {
                tracing::info!(target: "runner", %error, "OpenCode billing roots publication will retry on the next retention sweep");
            }
            self.settle_media_backfill();
            let listed: BTreeSet<&String> = refs.iter().collect();
            self.forget_unlisted_sessions(&listed);
            self.sweep_skips
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .retain(|session, _| listed.contains(session));
            let mut sets = self.sweep_sets.lock().unwrap_or_else(|p| p.into_inner());
            sets.active.retain(|session| listed.contains(session));
            sets.due.retain(|session, _| listed.contains(session));
            let first = sets.pass_ends.is_none();
            sets.pass_ends = Some(started + SWEEP_PASS);
            // A pass that hadn't finished when the next starts visits what it has left now.
            let left: Vec<String> = sets.backstop.drain(..).collect();
            visits.extend(left.into_iter().map(|session| (session, true)));
            if first {
                visits.extend(refs.into_iter().map(|session| (session, true)));
            } else {
                sets.backstop = refs.into();
            }
        }
        let now = self.now();
        let written = self.store.written.take();
        #[cfg(test)]
        super::tests_sweep_cost::count("written", written.len());
        {
            let mut sets = self.sweep_sets.lock().unwrap_or_else(|p| p.into_inner());
            // The pass's share for this tick: what it has left, spread over the seconds
            // it has left, so a pass of every session never lands on one tick.
            let seconds_left = sets
                .pass_ends
                .map_or(1, |ends| ends.saturating_duration_since(started).as_secs())
                .max(1);
            let share = sets
                .backstop
                .len()
                .div_ceil(usize::try_from(seconds_left).unwrap_or(usize::MAX));
            let share: Vec<String> = sets.backstop.drain(..share).collect();
            #[cfg(test)]
            super::tests_sweep_cost::count("backstop", share.len());
            visits.extend(share.into_iter().map(|session| (session, true)));
            let due: Vec<String> = sets
                .due
                .iter()
                .filter(|(_, at)| **at <= now)
                .map(|(session, _)| session.clone())
                .collect();
            #[cfg(test)]
            {
                super::tests_sweep_cost::count("active", sets.active.len());
                super::tests_sweep_cost::count("due", due.len());
            }
            for session in written
                .into_iter()
                .chain(sets.active.iter().cloned())
                .chain(due)
            {
                visits.entry(session).or_insert(false);
            }
        }
        #[cfg(feature = "test-support")]
        if let Some(request) = &advance {
            visits.insert(request.session_ref.clone(), true);
        }
        let mut backfilled = false;
        #[cfg(test)]
        super::tests_sweep_cost::count("selected", visits.len());
        for (session_ref, listed) in visits {
            // A session found other than through the full list is visited only if that
            // list would name it, as before.
            let next = {
                let next = self.sweep_visit(&session_ref, listed).await;
                backfilled |= next.1;
                next.0
            };
            let mut sets = self.sweep_sets.lock().unwrap_or_else(|p| p.into_inner());
            match next {
                Next::Now => {
                    sets.due.remove(&session_ref);
                    sets.active.insert(session_ref);
                }
                Next::At(at) => {
                    sets.active.remove(&session_ref);
                    match at {
                        Some(at) => sets.due.insert(session_ref, at),
                        None => sets.due.remove(&session_ref),
                    };
                }
                Next::Gone => {
                    sets.active.remove(&session_ref);
                    sets.due.remove(&session_ref);
                }
            }
        }
        // A media backfill step changed the pass's list: see whether the pass finished.
        if backfilled {
            self.settle_media_backfill();
        }
        #[cfg(feature = "test-support")]
        if let (Some(path), Some(request)) = (clock.as_deref(), advance) {
            if let Err(refusal) = self.acknowledge_test_retention_clock(path, &request) {
                tracing::warn!(target: "runner", reason = %refusal.message, "retention clock acknowledgement will retry");
            }
        }
    }

    /// One session's visit by [`Self::sweep`]: what every sweep did for each session, and
    /// what the session needs next. Also answers whether a media backfill step ran, which
    /// may have finished the backfill's pass.
    async fn sweep_visit(&self, session_ref: &str, listed: bool) -> (Next, bool) {
        #[cfg(test)]
        {
            super::tests_sweep_cost::count("visited", 1);
            *self
                .sweep_sets
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .visits
                .entry(session_ref.to_owned())
                .or_default() += 1;
        }
        let Some(guard) = self.try_lock_quiet(session_ref) else {
            let mut skips = self.sweep_skips.lock().unwrap_or_else(|p| p.into_inner());
            let skipped = skips
                .entry(session_ref.to_owned())
                .or_insert_with(|| super::SweepSkip {
                    since: tokio::time::Instant::now(),
                    passes: 0,
                    warned: false,
                });
            skipped.passes += 1;
            tracing::debug!(target: "runner", session = %session_ref, skipped = skipped.passes,
                "busy session skipped by periodic sweep");
            if !skipped.warned && skipped.since.elapsed() > std::time::Duration::from_secs(30) {
                skipped.warned = true;
                tracing::warn!(target: "runner", session = %session_ref, skipped = skipped.passes,
                    "periodic sweeps have skipped this busy session for over 30 seconds");
            }
            // Whoever holds the session may leave work for the sweep: try again next tick.
            #[cfg(test)]
            super::tests_sweep_cost::count("now/locked", 1);
            return (Next::Now, false);
        };
        self.sweep_skips
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
        let mut _guard = Some(guard);
        let session = self.sweep_session(session_ref);
        if self
            .host_waiting_on(
                session_ref,
                None,
                session
                    .as_ref()
                    .ok()
                    .and_then(Option::as_ref)
                    .map(|s| s.lineage.as_str()),
            )
            .is_err()
        {
            #[cfg(test)]
            super::tests_sweep_cost::count("now/held", 1);
            return (Next::Now, false);
        }
        let mut session = match session {
            Ok(Some(session)) => session,
            Ok(None) => return (Next::Gone, false),
            Err(_) => return (Next::At(Some(self.now().saturating_add(UNTIMED_MS))), false),
        };
        if !listed && !session.eligible {
            return (Next::Gone, false);
        }
        let upload_now = self.now();
        let uploads_due = self
            .store
            .snapshot(session_ref, |tx| tx.has_expired_uploads(upload_now));
        if matches!(uploads_due, Ok(true)) {
            // A send holds its gate across the gap between checking file references and
            // committing them, even if it has to release the session's mutation lock.
            if let Ok(_send) = self.send_mutex(session_ref).try_lock_owned() {
                if let Err(error) = self
                    .store
                    .write(session_ref, |tx| tx.expire_uploads(upload_now))
                {
                    tracing::warn!(target: "runner", %error, "upload expiry will retry on the next sweep");
                }
            }
        }
        let deadline = self.retention_deadline(
            session_ref,
            &session.lineage,
            session.retention,
            session.retention_policy.as_ref(),
            session.released,
            session.last_activity,
        );
        if session.expired_at.is_some()
            || self
                .expiry_for(session_ref, &session.lineage, deadline)
                .is_some()
        {
            drop(_guard.take());
            // A send to the session expires it too. Holding the session's send gate
            // keeps the two from retiring the same lifetime and finishing its cleanup
            // at once. It is taken without the session's lock, as a send takes it
            // first, and the session is read again under it: a send that held the
            // gate meanwhile may have expired it and started a new lifetime.
            let _gate = self.send_gate(session_ref).await;
            _guard = Some(self.lock(session_ref).await);
            let Ok(Some(session)) = self.session(session_ref) else {
                return (Next::Now, false);
            };
            if session.expired_at.is_none() && self.expiry(session_ref, &session).is_none() {
                // A send started a new lifetime meanwhile; the next tick looks at it.
                return (Next::Now, false);
            }
            let lineage = session.lineage.clone();
            if self.expire(session_ref, session, &mut _guard).await.is_ok() {
                let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
                state.pending.remove(session_ref);
                state.retries.remove(session_ref);
                drop(state);
                self.recovery_changed.notify_waiters();
                if self
                    .cleanup_complete(session_ref, &lineage)
                    .unwrap_or(false)
                {
                    return (Next::At(None), false);
                }
            }
            // The cleanup isn't finished: a host stop failed, or the host's copy waits
            // for Astrocyte (its acknowledgement, or its read watermark, which billing
            // asks for at most once a minute). It is tried again a minute on, not each
            // tick: each try publishes billing over every stored session, and a copy
            // deleted up to a minute after Astrocyte allows it is deleted as surely. A
            // step that gets further writes the session, which brings the next try sooner.
            return (Next::At(Some(self.now().saturating_add(UNTIMED_MS))), false);
        }
        if self.recovery_ready(session_ref).is_err() {
            #[cfg(test)]
            super::tests_sweep_cost::count("now/recovery", 1);
            return (Next::Now, false);
        }
        match self.try_restart_turn(session_ref, &mut _guard).await {
            Ok(true) => return (Next::Now, false),
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(target: "runner", session_ref, %error, "resuming the cut step will retry");
                return (Next::Now, false);
            }
        }
        // Terminal user commands are deleted a day after they ended. Their time isn't
        // read here: the backstop pass deletes them at most one pass late. A command
        // still running keeps its session in `active`, for its pulls.
        if let Err(error) = self.poll_sweep_user_commands(session_ref, &session).await {
            tracing::warn!(target: "runner", ?error, "user command status pull will retry");
        }
        let state = self.store.snapshot(session_ref, |tx| {
            let runs: Vec<RunRecord> = tx.live_runs_on(&session.lineage)?;
            let sends: Vec<SendRecord> = tx.live_sends_on(&session.lineage)?;
            let outstanding = !tx.deferred_interrupts()?.is_empty()
                || runs
                    .iter()
                    .any(|r| r.lineage == session.lineage && !r.terminal())
                || sends.iter().any(|s| {
                    s.lineage == session.lineage
                        && s.state == SendState::Accepted
                        && (s.delivered.is_none() || s.reconcile_deadline_ms.is_some())
                });
            Ok((outstanding, tx.commands_pending()?))
        });
        let (outstanding, commands) = state.as_ref().copied().unwrap_or((false, false));
        let unquiet = session.parked()
            && !self.quiescent_with_restore(
                session_ref,
                Some(session.restore_recovery.unwrap_or(false)),
            );
        if outstanding || unquiet {
            // A queued send is still outstanding, but only a foreground wake should
            // retry a relaunch that failed for good.
            if session.parked()
                && !session
                    .relaunch_failure
                    .as_deref()
                    .is_some_and(super::recovery::Failure::is_permanent_reason)
                && self.awaken_guarded(session_ref, &mut _guard).await.is_err()
            {
                return (Next::Now, false);
            }
            self.observe_locked(session_ref, &mut _guard).await;
            // Observation releases the lock for host I/O and may change lifecycle facts.
            // Pass that fresh, narrow view to the idle check instead of rereading the full session record.
            session = match self.sweep_session(session_ref) {
                Ok(Some(session)) => session,
                Ok(None) => return (Next::Gone, false),
                Err(_) => return (Next::Now, false),
            };
        }
        match self
            .park_if_idle_from(session_ref, &session, &mut _guard)
            .await
        {
            Ok(Some(current)) => session = current,
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(target: "runner", %error, "idle private host stop will retry")
            }
        }
        self.release_held(session_ref, &session).await;
        self.reseal_replies(session_ref, &session).await;
        // Replies a read found on an earlier form's digest are noted in memory, not
        // written, so a note waits for the session's next visit: at most one backstop
        // pass, after which reads go on serving the earlier text meanwhile.
        self.reseal_found(session_ref, &session).await;
        let backfill = self.backfill_media(session_ref, &session).await;
        let cut = self.cut_work_pending(session_ref).unwrap_or(false);
        if cut {
            drop(_guard.take());
            let _ = self.prepare_window(session_ref).await;
        }
        let live = session.ended_reason.is_none();
        let released = session.content.is_none()
            || self
                .released
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(session_ref);
        if state.is_err() || outstanding || unquiet || cut || (live && commands) || !released {
            #[cfg(test)]
            for (reason, present) in [
                ("now/state_error", state.is_err()),
                ("now/outstanding", outstanding),
                ("now/unquiet", unquiet),
                ("now/cut", cut),
                ("now/commands", live && commands),
                ("now/release", !released),
            ] {
                super::tests_sweep_cost::count(reason, usize::from(present));
            }
            return (Next::Now, backfill == Next::Now);
        }
        let now = self.now();
        let mut next = backfill
            .and(self.reseal_next(session_ref, now))
            .and(self.change_visit(&session, now));
        #[cfg(test)]
        {
            super::tests_sweep_cost::count("now/media", usize::from(backfill == Next::Now));
            super::tests_sweep_cost::count(
                "now/change",
                usize::from(self.change_visit(&session, now) == Next::Now),
            );
        }
        if let Some(deadline) = deadline {
            next = next.and(Next::At(Some(deadline.wall_due(session_ref))));
        }
        // `park_if_idle` stops an idle private host once the session has been quiet for
        // the idle wait; a host event since moves that time on, and an early visit only
        // finds it again. Past it, the host wasn't idle yet: ask again each tick.
        if !session.parked()
            && !session.head()
            && live
            && session.host.is_some()
            && !self.supervises_idle_parking(&session.harness)
        {
            #[cfg(test)]
            super::tests_sweep_cost::count(
                "now/idle_wait",
                usize::from(
                    self.idle_wait_ends(session_ref, session.last_activity)
                        .is_none(),
                ),
            );
            next = next.and(
                match self.idle_wait_ends(session_ref, session.last_activity) {
                    Some(ends) => Next::At(Some(ends)),
                    None => Next::Now,
                },
            );
        }
        (next, backfill == Next::Now)
    }

    /// What a pending plan change, or a flush, needs from the sweep. A visit applies one at
    /// its idle check (`park_if_idle`, then `apply_change`) only on a host that takes
    /// changes outside a run's start: there a flush, or a change that is due, is visited on
    /// each tick until it applies, and a change not yet due is visited when six hours
    /// pending make it due. A host that installs a change only at its next run's start
    /// (`run_start_surface`) takes it there, so a visit can do nothing for it and none is
    /// asked for.
    fn change_visit(&self, session: &super::sweep::SweepSession, now: u64) -> Next {
        if session.pending_no_surface() {
            return Next::At(None);
        }
        let Some(_) = &session.pending_policy else {
            return if session.flush_requested.unwrap_or(false) {
                Next::Now
            } else {
                Next::At(None)
            };
        };
        let Some(host) = self.hosts.get(&session.harness) else {
            return Next::Now;
        };
        if host.reinstalls_in_place() && !host.applies_between_runs() {
            return Next::At(None);
        }
        if session.change_due(now) {
            return Next::Now;
        }
        Next::At(
            session
                .pending_since_ms
                .map(|since| since.saturating_add(super::plan_notes::PENDING_CEILING_MS)),
        )
    }

    /// Have the next sweep visit `session_ref` whatever its due time, for tests on the
    /// real clock that check what a visit does without waiting out a minute's retry.
    #[cfg(test)]
    pub(crate) fn sweep_visits_next(&self, session_ref: &str) {
        self.sweep_sets
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .due
            .insert(session_ref.to_owned(), 0);
    }

    /// Once per session and process, once the session's harness store is known: drop
    /// every message body the runner still holds that the harness stores the same way.
    /// Bodies stored before the runner read messages back from the harness, or while
    /// it didn't yet know where they live, are released here; a failed pass retries on
    /// the next sweep.
    async fn release_held<'a>(
        &self,
        session_ref: &str,
        session: impl Into<super::sweep::Maintenance<'a>>,
    ) {
        let session = session.into();
        if !session.has_content
            || self
                .released
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(session_ref)
        {
            return;
        }
        let Ok(codec) = store::entry_codec::for_harness(session.harness) else {
            return;
        };
        let (mut released, mut kept, mut after) = (0, 0, None);
        loop {
            match self
                .store
                .release_held_later(session_ref, codec, after.take(), 256)
                .await
            {
                Ok(batch) => {
                    // The batch ran on a blocking thread; let tasks that queued meanwhile
                    // run before the next one.
                    tokio::task::yield_now().await;
                    // A row changed under the batch. Leave the pass unfinished: the next
                    // sweep runs it again from the start, and rows already released are
                    // no longer picked.
                    if batch.changed {
                        return;
                    }
                    released += batch.released;
                    kept += batch.kept;
                    match batch.next {
                        Some(next) => after = Some(next),
                        None => break,
                    }
                }
                Err(error) => {
                    tracing::warn!(target: "runner", session = session_ref, %error, "releasing held message bodies will retry");
                    return;
                }
            }
        }
        if released > 0 || kept > 0 {
            tracing::info!(target: "runner", session = session_ref, released, kept, "held message bodies checked against the harness's store");
        }
        // Call records from before calls stopped keeping their arguments drop them the
        // same way, once the harness holds the call's message with the same arguments.
        let (mut released, mut kept, mut after) = (0, 0, None);
        loop {
            match self
                .store
                .release_call_args_later(session_ref, codec, after.take(), 256)
                .await
            {
                Ok(batch) => {
                    // The batch ran on a blocking thread; let tasks that queued meanwhile
                    // run before the next one.
                    tokio::task::yield_now().await;
                    // A row changed under the batch. Leave the pass unfinished: the next
                    // sweep runs it again from the start, and rows already released are
                    // no longer picked.
                    if batch.changed {
                        return;
                    }
                    released += batch.released;
                    kept += batch.kept;
                    match batch.next {
                        Some(next) => after = Some(next),
                        None => break,
                    }
                }
                Err(error) => {
                    tracing::warn!(target: "runner", session = session_ref, %error, "releasing held call arguments will retry");
                    return;
                }
            }
        }
        if released > 0 || kept > 0 {
            tracing::info!(target: "runner", session = session_ref, released, kept, "held call arguments checked against the harness's store");
        }
        // Intake holds no body once the harness store is known, so nothing new is held
        // after this pass: the session is checked once per process.
        self.released
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session_ref.to_owned());
    }

    /// Run [`Runner::sweep`] in a loop. Between sweeps the watcher waits until `wake` is
    /// notified (a receipt changed, among other causes) or one second has passed, then
    /// runs one sweep to its end before it waits again. A notification never cuts a sweep
    /// short; one that comes during a sweep is kept by `wake` and starts the next sweep as
    /// soon as the current one ends. A slow sweep so delays the next one past the second.
    pub fn spawn_watcher(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let runner = Arc::downgrade(self);
        let wake = self.wake.clone();
        tokio::spawn(async move {
            loop {
                let _ = tokio::time::timeout(WATCH_INTERVAL, wake.notified()).await;
                let Some(runner) = runner.upgrade() else {
                    return;
                };
                runner.sweep().await;
            }
        })
    }
}

impl Runner {
    /// Give the steers the host still held untaken when their run's turn was stopped, and
    /// which it now runs in one turn of their own (`Host::untaken_steers`; Claude Code
    /// starts that turn right after its interrupt, taking in everything it held queued
    /// together), the run that turn belongs to. They leave the stopped run, which ends
    /// with its stop as usual. When an interrupting send was waiting with them, its turn
    /// takes them in, so they join its run as its steers; otherwise the first of them
    /// starts a new pending run, like an ordinary prompt the host was handed, and the
    /// others join that run. Every receipt is the hand-over already made, which lands on
    /// that run once a model request carries it; nothing is sent to the host again. The
    /// stopped run may have ended already, in a pass that read the runs before the stop
    /// was seen; the steers leave it all the same. This runs before any landing is read,
    /// and the host releases a steer before its turn's request can carry it, so the
    /// landing is always read as the new run's.
    fn start_runs_for_untaken_steers(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        host_session: &thalamus_harness::contract::SessionId,
        (runs, sends): (&mut Vec<RunRecord>, &mut Vec<SendRecord>),
        stored_runs: &mut Vec<(String, String)>,
    ) -> Result<(), Error> {
        // The sends handed over and still waiting for their result (an ordered steer waits
        // with a `pending` result until its receipt is final): steers, and a steer an
        // earlier pass already made the start of a run, which goes as a prompt (`queue`).
        let handed: Vec<(usize, DeliveryId)> = sends
            .iter()
            .enumerate()
            .filter(|(_, send)| {
                send.lineage == session.lineage
                    && send.state == SendState::Accepted
                    && matches!(send.delivery.as_str(), "steer" | "queue")
                    && !send.delivery_id.is_empty()
                    && !send.delivered.as_ref().is_some_and(|d| d.is_delivered())
            })
            .map(|(index, send)| (index, DeliveryId(send.delivery_id.clone())))
            .collect();
        if handed.is_empty() {
            return Ok(());
        }
        let ids: Vec<DeliveryId> = handed.iter().map(|(_, id)| id.clone()).collect();
        let groups = self
            .host_for(session)?
            .untaken_steers(&session.key, host_session, &ids);
        let mut changed_runs = BTreeSet::new();
        let mut changed_sends = Vec::new();
        let mut events = Vec::new();
        // Each steer and the run it leaves, which may have ended already.
        let mut left_runs: Vec<(String, String)> = Vec::new();
        for group in groups {
            let members: Vec<usize> = group
                .steers
                .iter()
                .filter_map(|id| {
                    handed
                        .iter()
                        .find(|(_, handed)| handed == id)
                        .map(|(index, _)| *index)
                })
                .collect();
            let Some(&first) = members.first() else {
                continue;
            };
            // The run the group's turn belongs to: the interrupting send's while it hasn't
            // ended; else the run the first steer started, in this pass or an earlier one
            // (only that start makes a steer go as a prompt).
            let joined = group
                .joins
                .as_ref()
                .and_then(|id| sends.iter().find(|send| send.delivery_id == id.0))
                .map(|send| send.run_id.clone())
                .filter(|run_id| {
                    runs.iter()
                        .any(|run| run.run_id == *run_id && !run.terminal())
                });
            let target = match joined {
                Some(target) => target,
                None if sends[first].delivery != "steer" => sends[first].run_id.clone(),
                None => {
                    let send = &mut sends[first];
                    if let Some(run) = runs.iter_mut().find(|run| run.run_id == send.run_id) {
                        run.steers.retain(|steer| *steer != send.send_id);
                        changed_runs.insert(run.run_id.clone());
                    }
                    left_runs.push((send.run_id.clone(), send.send_id.clone()));
                    let left = send.run_id.clone();
                    super::send::start_untaken_steer(send, session_ref);
                    runs.push(pending_ordered_run(session, send));
                    changed_runs.insert(send.run_id.clone());
                    changed_sends.push(first);
                    tracing::info!(target: "runner", session = session_ref, run = %left, send = %send.send_id,
                        next = %send.run_id, "a steer the host hadn't taken when its run was stopped starts the run of the turn that takes it");
                    events.push(
                        json!({"event": "send_requeued", "send_id": send.send_id, "run_id": left}),
                    );
                    send.run_id.clone()
                }
            };
            for &index in &members {
                let send = &mut sends[index];
                if send.run_id == target {
                    continue;
                }
                let left = send.run_id.clone();
                if let Some(run) = runs.iter_mut().find(|run| run.run_id == left) {
                    run.steers.retain(|steer| *steer != send.send_id);
                    changed_runs.insert(left.clone());
                }
                left_runs.push((left.clone(), send.send_id.clone()));
                send.run_id = target.clone();
                if let Some(run) = runs.iter_mut().find(|run| run.run_id == target) {
                    run.steers.push(send.send_id.clone());
                }
                changed_runs.insert(target.clone());
                changed_sends.push(index);
                tracing::info!(target: "runner", session = session_ref, run = %left, send = %send.send_id,
                    next = %target, "a steer the host hadn't taken when its run was stopped joins the run of the turn that takes it");
                events.push(
                    json!({"event": "send_requeued", "send_id": send.send_id, "run_id": left}),
                );
            }
            if self.host_for(session)?.needs_steer_replay()
                && sends[first]
                    .pi_replay
                    .as_ref()
                    .is_none_or(|replay| replay.run != target)
            {
                let replay = crate::pi_head::turn_end::Replay {
                    run: target,
                    members: members
                        .iter()
                        .map(|&index| sends[index].delivery_id.clone())
                        .collect(),
                    cleared: false,
                    retries: Default::default(),
                };
                for &index in &members {
                    sends[index].pi_replay = Some(replay.clone());
                    changed_sends.push(index);
                }
            }
        }
        if changed_sends.is_empty() {
            return Ok(());
        }
        let written = self.store.write(session_ref, |tx| {
            if tx.live_run_rows()? != *stored_runs {
                return Ok(None);
            }
            for index in &changed_sends {
                tx.put_send(&sends[*index].send_id, &sends[*index])?;
            }
            for (run_id, send_id) in &left_runs {
                tx.leave_run(run_id, send_id)?;
                if !runs.iter().any(|run| run.run_id == *run_id) {
                    if let Some(mut run) = tx.run_state::<RunRecord>(run_id)? {
                        run.steers.retain(|steer| steer != send_id);
                        tx.put_run_state(run_id, &run)?;
                    }
                }
            }
            for run in runs.iter().filter(|run| changed_runs.contains(&run.run_id)) {
                tx.put_run_state(&run.run_id, run)?;
            }
            for event in events {
                tx.event(event);
            }
            Ok(Some(tx.live_run_rows()?))
        })?;
        let Some(written) = written else {
            let promotions = pending_pi_promotions(session, sends);
            log_discarded_pi_promotions(session_ref, "start_untaken_steers", &promotions);
            if sends.iter().any(|send| is_pi_promoted_steer(session, send)) {
                self.schedule_pi_promotion_follow_up(session_ref);
            }
            return Err(runs_changed(session_ref));
        };
        *stored_runs = written;
        Ok(())
    }

    /// Moves each steer that landed after its own run had ended into the run the host took
    /// it in with, on a host that runs such a steer with its next run
    /// ([`host::Host::runs_late_steers_with_its_next_run`]): its message and the reply that
    /// follows it in the host's history are that run's, so that run ends on that reply.
    /// That run is the one whose own message the host was given: such a host runs one run
    /// at a time, and the runs waiting behind it have given the host nothing yet. With no
    /// such run, or more than one, the steer stays where it is. Only a steer whose landing
    /// the runner hasn't recorded yet moves, so it moves once.
    pub(super) fn join_late_steers(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<(), Error> {
        if !self.host_for(session)?.runs_late_steers_with_its_next_run() {
            return Ok(());
        }
        let (sends, runs): (Vec<SendRecord>, Vec<RunRecord>) =
            self.store.read(session_ref, |tx| {
                Ok((
                    tx.live_sends_on(&session.lineage)?,
                    tx.live_runs_on(&session.lineage)?,
                ))
            })?;
        let live = |run_id: &str| {
            runs.iter().any(|run| {
                run.run_id == run_id && run.lineage == session.lineage && !run.terminal()
            })
        };
        let mut late = Vec::new();
        for send in sends.iter().filter(|send| {
            send.delivery == "steer"
                && send.lineage == session.lineage
                && send.delivered.as_ref().is_none_or(|delivered| {
                    delivered.r#as == cortexkit_role_llm_runner::send::delivered_as::PENDING
                })
                && !live(&send.run_id)
        }) {
            let Some(receipt) = self
                .receipts
                .record(&DeliveryId(send.delivery_id.clone()))?
            else {
                continue;
            };
            if let (ReceiptState::Landed { .. }, Some(ids)) =
                (&receipt.state, receipt.host_metadata)
            {
                late.push((send.clone(), ids.message_id.0));
            }
        }
        if late.is_empty() {
            return Ok(());
        }
        let taking: Vec<&str> = runs
            .iter()
            .filter(|run| live(&run.run_id))
            .filter(|run| {
                sends.iter().any(|send| {
                    send.send_id == run.send_id && send.run_id == run.run_id && self.handed(send)
                })
            })
            .map(|run| run.run_id.as_str())
            .collect();
        let [joined] = taking.as_slice() else {
            return Ok(());
        };
        for (mut send, mid) in late {
            let left = std::mem::replace(&mut send.run_id, (*joined).to_owned());
            self.store.write(session_ref, |tx| {
                tx.put_send(&send.send_id, &send)?;
                tx.join_run(joined, &send.send_id)?;
                tx.bind_mid_owner(&mid, joined, None)?;
                if let Some(mut run) = tx.run_state::<RunRecord>(&left)? {
                    if run.steers.contains(&send.send_id) {
                        run.steers.retain(|id| *id != send.send_id);
                        tx.put_run_state(&left, &run)?;
                    }
                }
                Ok(())
            })?;
            tracing::info!(target: "runner", session = %session_ref, send_id = %send.send_id, from = %left, to = %joined,
                "a steer whose run had ended went in with the host's next run, and joins it");
        }
        self.store.window_changed(session_ref);
        Ok(())
    }

    /// Return `send`, an ordered steer chosen for a run whose model loop stopped before
    /// the steer's row reached the host, to the queue, or expire it when it carries an
    /// expiry. It leaves the run it was chosen for, and `receipt`, the reservation of
    /// native ids made for it, is retired `no_longer_current`.
    #[allow(clippy::too_many_arguments)]
    fn requeue_unlanded_steer(
        &self,
        session_ref: &str,
        send: &mut SendRecord,
        receipt: Option<&Receipt>,
        runs: &mut [RunRecord],
        changed_runs: &mut BTreeSet<String>,
        events: &mut Vec<Value>,
        now: u64,
    ) -> Result<(), Error> {
        let left = send.run_id.clone();
        let old_delivery = send.delivery_id.clone();
        for run in runs
            .iter_mut()
            .filter(|run| run.steers.contains(&send.send_id))
        {
            run.steers.retain(|id| *id != send.send_id);
            changed_runs.insert(run.run_id.clone());
        }
        if send
            .ordered
            .as_ref()
            .is_some_and(|order| order.expires_at_ms.is_some())
        {
            send.state = SendState::Expired;
            send.prompt = None;
            events.push(json!({"event": "send_expired", "send_id": send.send_id}));
        } else {
            // The prompt left the send record once the reservation held it.
            if send.prompt.is_none() {
                send.prompt = receipt.map(|receipt| receipt.request.text.clone());
            }
            super::send::requeue_ordered_steer(send, session_ref);
            events.push(json!({"event": "send_requeued", "send_id": send.send_id, "run_id": left}));
        }
        let in_memory = runs.iter().any(|run| run.run_id == left);
        self.store.write(session_ref, |tx| {
            tx.put_send(&send.send_id, send)?;
            if send.state == SendState::Accepted {
                tx.copy_send_uploads(&old_delivery, &send.delivery_id)?;
            }
            for run in runs.iter().filter(|run| changed_runs.contains(&run.run_id)) {
                tx.put_run_state(&run.run_id, run)?;
            }
            // A run that already ended is no longer among the live runs.
            if !in_memory {
                if let Some(mut run) = tx.run_state::<RunRecord>(&left)? {
                    if run.steers.contains(&send.send_id) {
                        run.steers.retain(|id| *id != send.send_id);
                        tx.put_run_state(&left, &run)?;
                    }
                }
            }
            Ok(())
        })?;
        if receipt.is_some() {
            self.ledger
                .lock()
                .map_err(|_| "ledger mutex poisoned")?
                .transition(
                    &DeliveryId(old_delivery),
                    ReceiptState::NotSent {
                        reason: NotSentReason::NoLongerCurrent,
                    },
                    Timestamp(now),
                )?;
        }
        self.store.window_changed(session_ref);
        Ok(())
    }
}

use std::collections::BTreeSet;

pub(super) fn pending_ordered_run(session: &SessionRecord, send: &SendRecord) -> RunRecord {
    RunRecord {
        held_calls: Vec::new(),
        restart: None,
        tag_rendered: session.render_tags,
        directives: send.directives.clone().unwrap_or_default(),
        run_id: send.run_id.clone(),
        lineage: session.lineage.clone(),
        send_id: send.send_id.clone(),
        state: "pending".into(),
        reason: None,
        error: None,
        end_detail: None,
        context_ceiling: None,
        calls: vec![],
        call_cursors: BTreeMap::new(),
        calls_lineage_changed: false,
        start_message: None,
        steers: vec![],
        cancel_requested: false,
        started_at: None,
        ended_at: None,
        structured_output: None,
        structured_request: send.structured_request.clone(),
        accepted_submits: Vec::new(),
        // Provisional: landing fixes the stamp and cache from the plan in effect at start.
        rich_ui: super::rich_ui::for_start(session),
        route_decision_id: send.route_decision_id.clone(),
        model: send.model.clone(),
        effort_change_cache: None,
        cache: super::cache_policy::of_frozen(&session.frozen),
    }
}

/// Replies the reseal pass reads back from the harness in one batch.
const RESEAL_BATCH: usize = 64;
/// How long the reseal pass waits after a failed batch before it tries again.
const RESEAL_RETRY: std::time::Duration = std::time::Duration::from_secs(60);
/// Messages the media backfill reads back from the OpenCode 2 server in one step, a few
/// at a time over the reader's pooled connections.
const MEDIA_BACKFILL_BATCH: usize = 32;
/// How long a session's media backfill waits after a step that couldn't read OpenCode 2.
const MEDIA_BACKFILL_RETRY: std::time::Duration = std::time::Duration::from_secs(60);

/// How long the watcher's backstop pass takes to visit every session once
/// ([`Runner::sweep`]): the longest a duty only that pass finds waits.
const SWEEP_PASS: std::time::Duration = std::time::Duration::from_secs(60);
/// When a visit can't tell when a session next has something to do, it is visited again
/// this many milliseconds on, a backstop pass's length.
const UNTIMED_MS: u64 = 60_000;

/// What a sweep's visit found a session to need next ([`Runner::sweep`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Next {
    /// Work is outstanding, or the visit couldn't tell: visit it on the next tick.
    Now,
    /// Nothing is outstanding until this time of the runner's clock, in milliseconds,
    /// or, with `None`, until the session is written or the backstop pass reaches it.
    At(Option<u64>),
    /// No session the sweep visits is stored under the reference: forget it.
    Gone,
}

impl Next {
    /// The sooner of two needs of one session.
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::Now, _) | (_, Self::Now) => Self::Now,
            (Self::Gone, other) | (other, Self::Gone) => other,
            (Self::At(Some(a)), Self::At(Some(b))) => Self::At(Some(a.min(b))),
            (Self::At(a), Self::At(b)) => Self::At(a.or(b)),
        }
    }
}

/// [`Next`] for a wait that ends at `at` of the monotonic clock, as a time of the runner's
/// clock, whose time now is `now`.
fn after_wait(at: std::time::Instant, now: u64) -> Next {
    let left = at.saturating_duration_since(std::time::Instant::now());
    if left.is_zero() {
        return Next::Now;
    }
    Next::At(Some(now.saturating_add(
        u64::try_from(left.as_millis()).unwrap_or(u64::MAX),
    )))
}
