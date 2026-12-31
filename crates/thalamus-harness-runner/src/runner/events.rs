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
use std::{future::Future, pin::Pin};
use thalamus_harness::{
    contract::DeliveryId,
    ledger::{NotSentReason, Receipt, ReceiptState, Timestamp},
};

mod carry;
mod dead_lines;
mod event_order;
mod pi_promotion;
mod recovery_pick;
mod relaunch;
#[cfg(test)]
mod relaunch_open_id_tests;
mod reseal;
mod shutdown;
mod standby;
mod startup_recovery;
mod sweep_tick;
#[cfg(any(test, feature = "test-seams"))]
mod test_support;
mod undelivered;
mod untaken_steers;

pub(crate) use carry::carry_concurrent_writes;
use pi_promotion::{
    defer_pi_promotion, is_pi_promoted_steer, log_discarded_pi_promotions, pending_pi_promotions,
};
use relaunch::{frozen_selections, relaunch_open_id, same_registrations};
use undelivered::{host_refused_error, starts, unsent_ending};
pub(super) use undelivered::{
    mark_not_delivered, not_delivered, stopped_before_start, HANDOVER_NOTHING_WRITTEN,
};
pub use undelivered::{permanent_handover_error, PROMPT_NOT_SENT};

const WATCH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);
pub(super) const RECOVERY_CONCURRENCY: usize = 4;
pub(super) const RECOVERY_WAIT: std::time::Duration = std::time::Duration::from_secs(30);
// The daemon allows 25 seconds for module shutdown. Use at most five seconds to seal
// runs, leaving time to tear down hosts even if a session lock or observation
// stalls. Runs left unsealed are recorded as runner_crash at the next start.
const SHUTDOWN_SEAL_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);
/// How long a prompt that an earlier input held back waits before it is offered to its host
/// again although nobody told how that input ended.
const HELD_BACK_RETRY_MS: u64 = 60_000;
const SUPERSEDED_BY_NEW_RUN: &str = "superseded_by_new_run";

fn interrupted_reason(recovering: bool, state: host::HostState, fallback: &str) -> String {
    if recovering {
        RUNNER_CRASH.into()
    } else if state == host::HostState::Ended {
        HOST_EXITED.into()
    } else {
        fallback.into()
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
        #[cfg(any(test, feature = "test-seams"))]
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
    #[cfg(any(test, feature = "test-support", feature = "test-seams"))]
    if store::session_facts::shadow_enabled() {
        assert_eq!(
            changed,
            whole_record_changed(),
            "observation changed a session field outside its narrow comparison"
        );
    }
    changed
}

#[derive(Default)]
pub struct Recovery {
    scan: RecoveryScan,
    running: bool,
    pending: BTreeSet<String>,
    active: BTreeSet<String>,
    priority: std::collections::VecDeque<String>,
    retries: BTreeMap<String, RecoveryRetry>,
    /// The hosts whose process is being started ([`Runner::host_starting`]).
    starting: Vec<super::held_ends::HeldHost>,
    /// The pending sessions that can't go on before one of those is there. They take up no
    /// place of a pass meanwhile, so the sessions of every other host go ahead of them.
    awaits_start: BTreeSet<String>,
}

#[derive(Default, PartialEq, Eq)]
enum RecoveryScan {
    #[default]
    Unrequested,
    Needed,
    Complete,
}

impl Recovery {
    fn scan_needed(&self) -> bool {
        self.scan == RecoveryScan::Needed
    }

    fn has_work(&self) -> bool {
        self.scan_needed() || !self.pending.is_empty()
    }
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

/// Whether run `run_id` must not start yet on a host that settles one turn before the next
/// (`Host::needs_settled_predecessor`): another run is still active, though its turn may be
/// over on the host, or a run that was created earlier hasn't started. `runs` are the
/// session's live runs, oldest first.
fn waits_for_earlier_run(runs: &[RunRecord], lineage: &str, run_id: &str) -> bool {
    let mut earlier = true;
    runs.iter().filter(|run| run.lineage == lineage).any(|run| {
        if run.run_id == run_id {
            earlier = false;
            return false;
        }
        run.state == "active" || (earlier && run.state == "pending")
    })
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
    pub const RUN_ENDING: &'static str =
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
    pub fn held_stall_reason(&self) -> Option<String> {
        self.held_stall_health().map(|(detail, _)| detail)
    }

    /// The health detail and the number of chats with silent hosts, excluding missing starts.
    pub fn held_stall_health(&self) -> Option<(String, usize)> {
        let names: Vec<String> = self
            .held_stalls
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .map(|(session, (runs, stall_ms))| {
                format!("{session} (runs {}, quiet {stall_ms} ms)", runs.join(", "))
            })
            .collect();
        let mut reasons = Vec::new();
        if !names.is_empty() {
            reasons.push(format!(
                "runs on a held host stay open while the host is quiet: {}",
                names.join("; ")
            ));
        }
        reasons.extend(self.stalled_starters.lock().unwrap_or_else(|p| p.into_inner())
            .iter().map(|(session, head)| format!(
                "held start blocks later starts: {session} (send {}, run {}) is missing from host history and queue",
                head.send_id, head.run_id,
            )));
        (!reasons.is_empty()).then(|| (reasons.join("; "), names.len()))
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

    /// A host that couldn't be reached answers again: the sessions whose recovery failed
    /// for that are tried at the next sweep instead of after their backoff, which can
    /// have grown to minutes while every chat on the host waits.
    pub fn host_reachable_again(&self) {
        let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
        let now = tokio::time::Instant::now();
        for retry in state.retries.values_mut() {
            if retry.last_error == host::HOST_UNKNOWN {
                retry.next_attempt = now;
            }
        }
        drop(state);
        self.recovery_changed.notify_waiters();
    }

    /// The process of `host` is being started, which can take many seconds. The recovery of its
    /// sessions waits for [`Self::host_started`], and so does whoever asks for one of them.
    pub fn host_starting(&self, host: super::held_ends::HeldHost) {
        let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
        state.starting.push(host);
    }

    /// The start of `host` is over, also if it failed: its sessions are recovered now, and
    /// each finds out for itself how its host is.
    pub fn host_started(&self, host: &super::held_ends::HeldHost) {
        let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
        state.starting.retain(|starting| starting != host);
        // A session of another host that still starts puts itself back.
        state.awaits_start.clear();
        drop(state);
        self.recovery_changed.notify_waiters();
        self.recovery_priority.notify_one();
        self.wake.notify_one();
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
        json!({"scanning":state.scan_needed(),"running":state.running,"pending":pending,
            "late_landing_proofs":self.late_landing_proofs.load(std::sync::atomic::Ordering::Relaxed),
            "history_read_retries":self.history_read_retries.load(std::sync::atomic::Ordering::Relaxed),
            "history_changing_refusals":self.history_changing_refusals.load(std::sync::atomic::Ordering::Relaxed)})
    }
    pub async fn observe(&self, session_ref: &str) {
        let mut guard = Some(self.lock(session_ref).await);
        if self.follows_folder() {
            self.observe_locked_inner(session_ref, &mut guard, false)
                .await;
        } else {
            self.observe_locked(session_ref, &mut guard).await;
        }
    }

    /// A host with no event stream of its own, such as a person-started Pi, reports
    /// its state changes; observe the session as a host event would make it do.
    pub async fn host_reported(&self, session_ref: &str) {
        self.observe(session_ref).await;
    }

    pub fn close_steer_replays(&self) {
        for host in self.hosts.values() {
            host.close_steer_replays();
        }
    }

    /// Revisit outstanding work as soon as the host can serve its stored messages.
    /// Queue a wake-up even if the watcher has not started yet, as during startup.
    pub fn host_ready(&self) {
        self.wake.notify_one();
    }

    /// An idle Pi may have no further events. Give its pending promotion a sweep visit
    /// even if the observation that found it made no write.
    fn schedule_pi_promotion_follow_up(&self, session_ref: &str) {
        self.store.written.mark(session_ref);
        self.wake.notify_one();
    }

    /// Bring `session_ref`'s records up to date. Callers hold its lock.
    ///
    /// Boxed here, in a frame of its own: the future takes 16 KiB, and a debug build would set
    /// room aside for it in every caller's frame at each place that awaits it.
    pub(super) fn observe_locked<'a>(
        &'a self,
        session_ref: &'a str,
        guard: &'a mut Option<super::session_lock::SessionGuard>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let observation = self.observe_locked_inner(session_ref, guard, false);
            if self.follows_folder() {
                super::follows_folder::NO_FOLDER_STARTS
                    .scope((), observation)
                    .await;
            } else {
                observation.await;
            }
        })
    }

    /// As [`Self::observe_locked`], for a caller whose message this look is to hand over, and
    /// who holds the send gate: an accepted send's own task, also for an ordered send whose
    /// delivery the look chooses, and a message that was just moved into the running turn.
    pub(super) fn observe_locked_at_send<'a>(
        &'a self,
        session_ref: &'a str,
        guard: &'a mut Option<super::session_lock::SessionGuard>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(self.hand_over_at_a_look(session_ref, guard, true))
    }

    /// When the session changed while the host was asked, the look's answer is thrown away, and
    /// the message would wait for the next pass, up to a second. A running turn could take its
    /// next step without it, so the host is asked again.
    async fn hand_over_at_a_look(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        holds_send_gate: bool,
    ) {
        const TRIES: usize = 5;
        for _ in 0..TRIES {
            let look = self.observe_locked_inner(session_ref, guard, holds_send_gate);
            if !look.await {
                break;
            }
        }
    }

    /// Answers whether the look was thrown away because the session changed meanwhile.
    async fn observe_locked_inner(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        holds_send_gate: bool,
    ) -> bool {
        if super::recovery_reads::local_only() || self.has_moving_index(session_ref) {
            return false;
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
                    return false;
                }
                self.observation_errors
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(session_ref);
            }
            Err(error) => {
                if super::io_phase::stale(&error) || self.has_moving_index(session_ref) {
                    return super::io_phase::stale(&error);
                }
                self.observation_errors
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(session_ref.into(), error.to_string());
                tracing::warn!(target: "runner", reason = "observe_failed", error = %error, "runner state was not refreshed");
            }
        }
        false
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

    /// Whether the session's history must stay as it is indexed: it is moving, or its harness
    /// data are still being brought back.
    pub(super) fn has_moving_index(&self, session_ref: &str) -> bool {
        matches!(
            self.store.cuts.gate.check_served(session_ref),
            Err(crate::agent_data::freeze::Frozen::Moving(_)
                | crate::agent_data::freeze::Frozen::Returning(_))
        )
    }

    /// Relaunch the private host for a lineage whose host this module no longer holds
    /// (after a module restart, say), resuming the same native session.
    pub async fn relaunch(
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
        // Check only hosts that register their own tools. In-place installers and hosts
        // that serve admission's tools both use the definitions frozen in the record;
        // neither returns a new registration to compare when it relaunches.
        if !selected_host.reinstalls_in_place()
            && !selected_host.serves_admitted_tools()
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
    pub fn background_recovery(
        self: &Arc<Self>,
    ) -> impl std::future::Future<Output = ()> + Send + 'static {
        self.expect_recovery();
        let runner = self.clone();
        async move {
            if let Err(error) = runner.recover_pending().await {
                tracing::warn!(target: "runner", reason = "recovery_scan_failed", error = %error, "startup recovery will retry from the watcher");
            }
            runner.resume_output_refs_at_start();
            // The part numbers of old messages, filled in the background a few sessions at
            // a time; nothing waits for it.
            runner.start_number_fill();
            runner.start_sealing();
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
            runner.start_event_prune().await;
            runner.tie_strayed_sends().await;
            runner.check_message_counts().await;
        }
    }

    /// A transient condition may clear and is retryable with the same request
    /// (llm-runner 0.3.2 CONTRACT.md §12.1, lines 1850 and 1856–1858).
    pub fn recovery_ready(&self, session_ref: &str) -> Result<(), Refusal> {
        let state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
        if state.scan_needed() || state.pending.contains(session_ref) {
            return Err(Refusal::transient(
                "the session is recovering after a module restart",
            ));
        }
        Ok(())
    }

    /// Marks the startup scan as needed so requests for sessions whose host survived the
    /// restart wait until recovery can reattach them. If the watcher already scanned,
    /// background recovery does not queue the same sessions again.
    pub fn expect_recovery(&self) {
        let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
        if state.scan == RecoveryScan::Unrequested {
            state.scan = RecoveryScan::Needed;
        }
    }

    /// Whether a live stored `harness` session, the one whose host names it `native`, is
    /// still waiting for this instance's recovery: the startup scan hasn't run, or the
    /// session's recovery hasn't finished. While nothing is left to recover this answers
    /// at once, without reading the store.
    pub fn recovering_native(&self, harness: &str, native: &str) -> Result<bool, Error> {
        {
            let state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
            if !state.scan_needed() && state.pending.is_empty() {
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
    pub async fn wait_for_recovery(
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
                    if !state.scan_needed() && !state.pending.contains(session_ref) {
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
                scan_needed = state.scan_needed(), running = state.running,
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
        self.recovery.lock().unwrap_or_else(|p| p.into_inner()).scan = RecoveryScan::Needed;
        self.recover_pending().await.map(drop)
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
    pub(super) async fn observe_inner(
        &self,
        session_ref: &str,
        recovering: bool,
        guard: &mut Option<super::session_lock::SessionGuard>,
        holds_send_gate: bool,
    ) -> Result<host::HostState, Error> {
        self.store.cuts.gate.check_served(session_ref)?;
        #[cfg(any(test, feature = "test-seams"))]
        let load = super::tests_sweep_cost::work("observe initial full record load");
        let resume = self.resume_after_restart();
        let initial = self.store.read(session_ref, |tx| {
            let session = tx.session::<SessionRecord>()?;
            let waiting = Self::observation_wait_in(tx, session.as_ref(), resume);
            Ok((session, waiting))
        });
        #[cfg(any(test, feature = "test-seams"))]
        drop(load);
        self.host_waiting_on(
            session_ref,
            None,
            initial
                .as_ref()
                .ok()
                .and_then(|(session, _)| session.as_ref())
                .map(|s| s.lineage.as_str()),
        )?;
        let (Some(mut session), waiting) = initial? else {
            self.stalled_starters.lock().unwrap().remove(session_ref);
            return Ok(host::HostState::Unknown);
        };
        if waiting? || self.replacing_workdir(session_ref) {
            return Ok(host::HostState::Busy);
        }
        // Before the host is asked anything: one that may not be launched can't answer.
        self.end_sends_for_catalog(session_ref, guard, &session)
            .await?;
        if session.expired_at.is_some() || session.parked {
            self.stalled_starters.lock().unwrap().remove(session_ref);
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
        #[cfg(any(test, feature = "test-seams"))]
        let clone = super::tests_sweep_cost::work("observe full record clone");
        let original = Box::new(session.clone());
        #[cfg(any(test, feature = "test-seams"))]
        drop(clone);
        if !recovering {
            self.drain_deferred_interrupts(session_ref, guard).await?;
        }
        // No turn starts while a chat's first history is read in, so there is nothing to ask the
        // host about. Each stored batch would also throw the answer away, and a reader that
        // watches a long history come in asks several times a second. A reading that ended
        // early goes on below, for the sends that wait for it.
        if session.history_intake_open
            && !recovering
            && self.intake_running(session_ref)
            && self
                .store
                .snapshot(session_ref, |tx| tx.live_runs::<RunRecord>())?
                .iter()
                .all(|run| run.state != "active")
        {
            return Ok(host::HostState::Unknown);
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
            self.host_failed_before(session_ref, cause)?;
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
        let selected_on = self.selected_turn_on(&session.harness);
        let selected_order = selected_on && sends.iter().any(super::selected_turn::tagged);
        // Keep this pass's idle read with its starter. Even if another pass settles
        // that send during host I/O, the next starter needs a fresh boundary read.
        let starter_head = if holder_managed || session.hold.is_some() || selected_order {
            self.store.snapshot(session_ref, |tx| {
                Ok(self
                    .starter_head_in(tx, &session, &sends)?
                    .map(|send| send.send_id.clone()))
            })?
        } else {
            None
        };
        let starter_turn = |send: &SendRecord| {
            starter_head
                .as_ref()
                .is_none_or(|head| head == &send.send_id)
        };
        let settles_first = self.host_for(&session)?.needs_settled_predecessor()
            || super::answer_check::applicable(&session).is_some();
        let pi_promotions = pending_pi_promotions(&session, &sends);
        let has_pi_promotion = session.harness == crate::runner::host::PI
            && sends
                .iter()
                .any(|send| is_pi_promoted_steer(&session, send));
        if session.harness == crate::runner::host::PI
            && sends.iter().any(|send| {
                send.ordered
                    .as_ref()
                    .is_some_and(|order| order.pi_resume.is_some())
            })
        {
            if let Some((run_id, resume)) = self.pending_pi_promotion(session_ref)? {
                // This prompt is already in Pi's history, ahead of any queued send.
                // Give its turn the next request before handing Pi any more words.
                if let Some(send) = sends.iter().find(|send| send.run_id == run_id) {
                    return self
                        .observe_pi_promotion(session_ref, &session, send, &resume, state, guard)
                        .await;
                }
                return Ok(host::HostState::Busy);
            }
        }
        // A recovered interrupt must finish stopping the previous turn before its prompt
        // is delivered. A send with tools to install at run start also holds the send
        // gate so no other prompt reaches the old process, and so does a start that may first
        // move the chat to its project's folder. No path waits for the gate, and none takes it
        // when the caller holds it already: `holds_send_gate` has to say so, or the pass would
        // give up at the caller's own gate.
        let undelivered = sends
            .iter()
            .any(|send| send.state == SendState::Accepted && send.delivered.is_none());
        let needs_gate = sends.iter().any(|send| send.interrupt_target.is_some())
            || (undelivered
                && (self.tool_change_at_run_start(&session).is_some()
                    || self.starts_may_move(&session)));
        let _send_gate = if needs_gate && !holds_send_gate {
            match self.send_mutex(session_ref).try_lock_owned() {
                Ok(gate) => Some(gate),
                Err(_) => return Ok(state),
            }
        } else {
            None
        };
        // Confirm handed-off inputs before choosing modes for older queued sends.
        // A newly landed owner input can open the run those sends must join.
        sends.sort_by_key(|send| {
            (
                !send.reminder,
                super::selected_turn::waits_for_boundary(send),
            )
        });
        // The runs are read once and held for the whole pass, which releases the session's
        // lock each time it waits on the host. Those waits check the session and its
        // window, not its runs (`io_phase`), and a run can change with neither: another
        // pass ends it by a refused step, its owner cancels it, a tool call is handed
        // back. So the runs are also kept as stored (`stored_runs`), and each write of
        // this pass's runs below first requires the store to hold them unchanged.
        let (mut runs, mut stored_runs) = self.store.read(session_ref, |tx| {
            tx.live_runs_with_rows_on::<RunRecord>(&session.lineage)
        })?;
        self.kick_observed_model_change(session_ref, &session, &runs);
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
        let starts_held = session.history_intake_open
            || self.intake_scheduled(session_ref)
            || self.host_drain_phase(&session).is_some();
        self.read_history_for_waiting(session_ref, &session, &sends);
        // A queued ordered send cannot start a run. Reserve the next owner's
        // pending run so its steers can be staged before that input starts the
        // host, rather than racing the first model request's transform.
        let starting = (!starts_held
            && !self.held(session_ref)
            && state == host::HostState::Idle
            && !runs.iter().any(|run| run.state == "active"))
        .then(|| {
            sends.iter().find_map(|send| {
                (send.ordered.is_none()
                    && starter_turn(send)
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
        let mut holder_full = false;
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
            .map(|refusal| {
                let why = self.step_refusal_why(session_ref, refusal);
                (
                    refusal.run_id.clone(),
                    refusal.run_error(&session, why.as_deref()),
                )
            });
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
        // Read after the runs: a chat answers that it is idle only while no run is live, and
        // a send joins a run only while the stored runs are the ones read above.
        let kept_by_move = self.keeps_waiting_sends(session_ref)?;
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
            // The agent's stored result decides what becomes of it (`answer_notes`).
            if super::answer_notes::is_in_answer(send) {
                continue;
            }
            let selected = super::selected_turn::tagged(send);
            if selected
                && !selected_on
                && self
                    .receipts
                    .record(&DeliveryId(send.delivery_id.clone()))?
                    .is_none_or(|receipt| {
                        matches!(
                            receipt.state,
                            ReceiptState::Accepted | ReceiptState::NotSent { .. }
                        )
                    })
            {
                // A reader-only build can still reconcile deliveries already handed over,
                // but must leave the unsent ones for an explicit withdrawal or a writer.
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
            if let Some(ordered) = send
                .ordered
                .as_ref()
                .filter(|_| super::selected_turn::waits_for_boundary(send))
            {
                if ordered.expires_at_ms.is_some_and(|at| now >= at) {
                    send.state = SendState::Expired;
                    send.prompt = None;
                    changed_sends.push(index);
                    events.push(json!({"event": "send_expired", "send_id": send.send_id}));
                    continue;
                }
                if kept_by_move {
                    continue;
                }
                let busy = state != host::HostState::Idle
                    || starting.is_some()
                    || (selected && runs.iter().any(|run| run.state == "active"));
                if selected && busy {
                    continue;
                }
                if busy
                    && super::temperature::Terms::named_by(send)
                    && runs
                        .iter()
                        .rev()
                        .find(|run| {
                            run.lineage == session.lineage
                                && (run.state == "active"
                                    || starting.as_ref().is_some_and(|(_, id)| id == &run.run_id))
                        })
                        .is_some_and(|run| !super::temperature::Terms::of_record(run).admit(send))
                {
                    // This run cannot take any joining mode in the list. An idle start
                    // still gets its chance when the running turn ends.
                    continue;
                }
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
                    if busy
                        && send.send_awaits.is_some()
                        && self.host_drain_phase(&session).is_none()
                    {
                        self.store
                            .write(session_ref, |tx| tx.set_send_awaits(&send.send_id, None))?;
                    }
                    continue;
                };
                if selected && mode != cortexkit_role_llm_runner::delivery_order::Mode::IdleStart {
                    continue;
                }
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
                    if drain.is_some()
                        && mode == cortexkit_role_llm_runner::delivery_order::Mode::IdleStart
                    {
                        self.mark_drain_wait(session_ref, &session, &send.send_id)?;
                    }
                    continue;
                }
                #[cfg(any(test, feature = "test-support", feature = "test-seams"))]
                if mode == cortexkit_role_llm_runner::delivery_order::Mode::IdleStart
                    && super::test_queue::held(session_ref)
                {
                    continue;
                }
                if self.stops_everything(session_ref) {
                    continue;
                }
                if mode == cortexkit_role_llm_runner::delivery_order::Mode::IdleStart
                    && (self.held(session_ref) || !starter_turn(send)
                        // Host idle can precede the previous run's committed ending.
                        || (!selected_order && settles_first
                            && runs.iter().any(|r| r.lineage == session.lineage && !r.terminal()))
                        || (selected_order && runs.iter().any(|run| run.state == "active"))
                         || ((holder_managed || session.hold.is_some() || selected_order)
                            && !self.starter_has_turn(session_ref, &session, send)?))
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
                send.ordered.as_mut().expect("an ordered send").landed_as = Some(mode);
                if !selected {
                    send.delivery =
                        if mode == cortexkit_role_llm_runner::delivery_order::Mode::Steer {
                            "steer"
                        } else {
                            "queue"
                        }
                        .into();
                }
                let chosen_from = send.delivery_id.clone();
                if let Some(active) = active.filter(|_| send.delivery == "steer") {
                    send.run_id = active.run_id.clone();
                    if let Some(base) = send.delivery_id.strip_suffix(":start") {
                        send.delivery_id = format!("{base}:join");
                    }
                    active.steers.push(send.send_id.clone());
                    changed_runs.insert(active.run_id.clone());
                } else {
                    runs.push(pending_ordered_run(
                        &session,
                        send,
                        self.run_catalog_period(&session),
                    ));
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
                                && super::selected_turn::waits_for_boundary(&stored)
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
                    if stopped || self.kept_steer_expired(&session, send, now)? {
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
                                &session,
                                send,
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
                        if drain.is_some() {
                            self.mark_drain_wait(session_ref, &session, &send.send_id)?;
                        }
                        continue;
                    }
                    // The send starts a run of its own that hasn't started: what follows
                    // may hand it over again, or end it as never delivered.
                    let starts_pending = runs.iter().any(|run| {
                        run.run_id == send.run_id
                            && run.send_id == send.send_id
                            && run.state == "pending"
                    });
                    if starts_pending
                        && (!starter_turn(send)
                            || (selected
                                && (state != host::HostState::Idle
                                    || runs.iter().any(|run| run.state == "active")))
                            || (!selected
                                && settles_first
                                && waits_for_earlier_run(&runs, &session.lineage, &send.run_id)))
                    {
                        continue;
                    }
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
                    let mut refused = None;
                    if let Some(request) = send
                        .prompt
                        .as_deref()
                        .filter(|_| session.ended_reason.is_none())
                        .and_then(|p| self.delivery_request(&session, send, p))
                    {
                        if !Box::pin(self.run_start_preflight(
                            session_ref,
                            guard,
                            &session,
                            send,
                            false,
                        ))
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
                            .map_err(super::io_phase::passed_on)?
                            {
                                break;
                            }
                            send.interrupt_target = None;
                        }
                        let Some(handed) = self
                            .offer_delivery(
                                session_ref,
                                guard,
                                &session,
                                send,
                                request,
                                super::delivery::Offer::Unrecorded,
                            )
                            .await?
                        else {
                            break;
                        };
                        tried = true;
                        refused = handed.as_ref().err().map(|error| format!("{error:?}"));
                        if matches!(handed, Err(host::HandoverError::HostNotReady)) {
                            host_not_ready = true;
                        }
                    }
                    match self
                        .receipts
                        .record(&DeliveryId(send.delivery_id.clone()))?
                    {
                        Some(receipt) => receipt,
                        None if send.reminder => {
                            super::answer_check::not_delivered(
                                send,
                                &mut runs,
                                &mut events,
                                &mut changed_runs,
                            );
                            retire.push(send.delivery_id.clone());
                            changed_sends.push(index);
                            continue;
                        }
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
                                tracing::info!(target: "runner", session = session_ref, send = %send.send_id, error = refused.as_deref(),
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
                            tracing::warn!(target: "runner", session = session_ref, send = %send.send_id, error = refused.as_deref(),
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
            #[cfg(any(test, feature = "test-seams"))]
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
                if (!starter_turn(send)
                    || (selected && runs.iter().any(|run| run.state == "active"))
                    || (!selected
                        && settles_first
                        && waits_for_earlier_run(&runs, &session.lineage, &send.run_id)))
                    && runs
                        .iter()
                        .any(|run| run.run_id == send.run_id && run.send_id == send.send_id)
                {
                    continue;
                }
                if !Box::pin(self.run_start_preflight(session_ref, guard, &session, send, false))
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
                        &session,
                        send,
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
            if super::answer_check::cannot_deliver(send, &receipt.state) {
                super::answer_check::not_delivered(send, &mut runs, &mut events, &mut changed_runs);
                retire.push(send.delivery_id.clone());
                changed_sends.push(index);
                continue;
            }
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
            // After reattach, queued sends can go ahead once the first complete
            // read or its time bound ends the earlier run as unknown (llm-runner
            // contract §14.4 R5).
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
                    // The host's turn is over (the host is idle or gone) for a run whose
                    // prompt it may or may not have taken. A run whose model step the
                    // module refused before it was sent ends now with that
                    // refusal, and one its caller cancelled ends `cancelled`: neither
                    // waits out the reconcile deadline, which only settles the send.
                    let turn_over = matches!(state, host::HostState::Idle | host::HostState::Ended);
                    let never_sent = refusal_error
                        .as_ref()
                        .filter(|(run_id, error)| {
                            *run_id == send.run_id && super::steps::never_sent(&error.provider_code)
                        })
                        .map(|(_, error)| error.clone());
                    if let Some(run) = runs.iter_mut().find(|r| {
                        turn_over
                            && r.run_id == send.run_id
                            && r.send_id == send.send_id
                            && r.state == "pending"
                            && (r.cancel_requested || never_sent.is_some())
                    }) {
                        if run.cancel_requested {
                            run.state =
                                cortexkit_role_llm_runner::run::states::CANCELLED.to_owned();
                        } else {
                            run.state = cortexkit_role_llm_runner::run::states::ERROR.to_owned();
                            run.error =
                                never_sent.map(crate::neutral::media_refusal::run_error_wire);
                        }
                        refusal_reported |= refusal_error
                            .as_ref()
                            .is_some_and(|(run_id, _)| *run_id == run.run_id);
                        run.ended_at = Some(now);
                        changed_runs.insert(run.run_id.clone());
                        session.last_activity = now;
                        tracing::info!(target: "runner", session = session_ref, run = %run.run_id,
                            state = %run.state, "a pending run whose prompt's outcome is unknown ended once its host's turn was over");
                        events.push(
                            json!({"event": "run_ended", "run_id": run.run_id, "state": run.state}),
                        );
                        continue;
                    }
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
                    if send.delivered.as_ref().is_some_and(|d| d.r#as == "unknown")
                        && send.reconcile_deadline_ms.is_some_and(|deadline| {
                            now >= deadline.saturating_add(LATE_LANDING_WAIT_MS)
                        })
                    {
                        send.reconcile_deadline_ms = None;
                        changed_sends.push(index);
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
                        | causes::HOLDER_FULL
                )
            }) {
                if permanent_refusal.is_none()
                    && session.ended_reason.is_none()
                    && send.delivered.is_none()
                    && runs.iter().any(|run| starts(run, send))
                {
                    let stopped = stopped_before_start(send, &runs);
                    // An earlier input held this one back. It is handed over again once that
                    // input's outcome is known. When nobody tells it (the input names nothing
                    // that can be read, or an earlier version recorded this receipt without a
                    // name), it is offered again after a while: the host refuses it as before
                    // for as long as the earlier input holds it back.
                    let held_back = proof.cause
                        == thalamus_harness::ledger::not_forwarded_causes::BLOCKED
                        && (proof.blocked_by.is_none() || !receipt.blocker_resolved);
                    let waits = now < receipt.updated_at.0.saturating_add(HELD_BACK_RETRY_MS);
                    if held_back && waits && !stopped {
                        continue;
                    }
                    // A full holder says nothing about this prompt or its host, so it
                    // doesn't use up the one second try. The host wait recorded below
                    // ends the send when it stays full.
                    let full =
                        proof.cause == thalamus_harness::ledger::not_forwarded_causes::HOLDER_FULL;
                    holder_full |= full;
                    if !stopped && (full || held_back || !send.redelivered) {
                        let earlier =
                            super::send::hand_over_again(send, receipt.request.text.clone());
                        send.redelivered |= !full && !held_back;
                        moved_uploads.push((earlier, send.delivery_id.clone()));
                    } else {
                        not_delivered(
                            send,
                            &mut runs,
                            if stopped {
                                cortexkit_role_llm_runner::send::REASON_WITHDRAWN
                            } else {
                                cortexkit_role_llm_runner::send::REASON_HANDOVER_FAILED
                            },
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
                && runs.iter().any(|run| starts(run, send))
            {
                if stopped_before_start(send, &runs) {
                    not_delivered(
                        send,
                        &mut runs,
                        cortexkit_role_llm_runner::send::REASON_WITHDRAWN,
                        None,
                        now,
                        &mut events,
                        &mut changed_runs,
                    );
                    retire.push(send.delivery_id.clone());
                    changed_sends.push(index);
                    continue;
                }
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
            if session.harness == crate::runner::host::PI
                && matches!(receipt.state, ReceiptState::Landed { .. })
            {
                use super::promote::SteerReply;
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
                                self.store
                                    .content
                                    .adapters
                                    .promoted_steer_reply(session.content.as_ref(), mid),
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
                            run.reply_method = super::reply_method::for_start(&session);
                            super::answer_check::Answered::landed(&mut run.answered, &session);
                            run.turn_end_stamp =
                                super::turn_end_stamp::Recorded::for_start(&session);
                            // So is its cache policy: a refresh accepted since the send
                            // reaches this run, and none accepted from now on does.
                            run.cache = super::cache_policy::of_frozen(&session.frozen);
                            run.hook_generation = session.hook_generation();
                            changed_runs.insert(run.run_id.clone());
                            events.push(run.started_event());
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
        let cut_checked = session.harness == crate::runner::host::CLAUDE_CODE
            && super::run_params::of_session(&session.frozen)
                .max_output_tokens
                .is_some();
        // OpenCode 2 can retry a failed reply within its turn, but not after it has
        // started producing replies for a different turn in this native session.
        let seals_superseded = session.harness == host::OPENCODE2
            && runs
                .iter()
                .any(|r| r.lineage == session.lineage && r.state == "active")
            && self.host_for(&session)?.retries_failed_replies();
        let (
            replies,
            entries,
            read,
            completed_steps,
            starts,
            latest_users,
            turn_prompts,
            cut_runs,
            open_calls,
            successor_replies,
        ) =
            self.store.snapshot(session_ref, |tx| {
                let mut replies = Vec::new();
                let mut entries = Vec::new();
                let mut steps = BTreeMap::new();
                let mut starts = Vec::new();
                let mut successor_replies = Vec::new();
                let mut latest_users = BTreeMap::new();
                let mut turn_prompts = BTreeMap::new();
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
                    if latest_user.is_none() && session.harness == crate::runner::host::PI {
                        // The resumed turn uses the stored prompt without moving its index row.
                        latest_user = tx.pi_resume_of(run)?.map(|resume| resume.mid);
                    }
                    let asked = match &latest_user {
                        Some(mid) => tx.entry_ordinal(&session.lineage, mid)?,
                        None => None,
                    };
                    // OpenCode 2 names each turn it kept the end of by its prompt, and a
                    // resumed run's turn is the one its hidden trigger started. The run's
                    // newest stored prompt names the cut turn instead, unless it was
                    // stored after the cut (a steer into the resumed turn).
                    if session.harness == crate::runner::host::OPENCODE2 {
                        if let Some((trigger, through)) = run.resumed_turn() {
                            let through = match through {
                                Some(mid) => tx.entry_ordinal(&session.lineage, mid)?,
                                None => None,
                            };
                            if !matches!((asked, through), (Some(asked), Some(through)) if asked > through)
                            {
                                turn_prompts.insert(run.run_id.clone(), trigger.to_owned());
                            }
                        }
                    }
                    if let Some(mid) = latest_user {
                        latest_users.insert(run.run_id.clone(), mid);
                    }
                    if let Some(entry) =
                        tx.last_assistant_index_of_run(&session.lineage, &run.run_id)?
                    {
                        if session.excluded_message_ids.contains(&entry.mid) {
                            continue;
                        }
                        // The runner can store a new prompt before it records the previous
                        // turn's ending. Only attributed host output proves the host moved on.
                        if let Some(start) = facts.start.filter(|_| seals_superseded && entry.origin == "host") {
                            successor_replies.push((run.run_id.clone(), start));
                        }
                        replies.push((run.run_id.clone(), asked));
                        entries.push(entry);
                    }
                }
                let read = tx.body_read(&mut entries)?;
                if seals_superseded && !starts.is_empty() {
                    // A successor may already have finished when an observation was
                    // discarded. Look at host output, not the latest prompt, which
                    // could belong to yet another turn.
                    if let Some(id) = tx.newest_assistant_index(&session.lineage)?
                        .and_then(|entry| entry.run_id)
                        .filter(|id| !runs.iter().any(|run| run.run_id == *id))
                    {
                        if tx.run_state::<RunRecord>(&id)?.is_some_and(|run| {
                            run.started_at.is_some() && run.lineage == session.lineage
                        }) {
                            if let Some(start) = tx.run_facts(&session.lineage, &id)?.and_then(|facts| facts.start) {
                                successor_replies.push((id, start));
                            }
                        }
                    }
                }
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
                    turn_prompts,
                    cut_runs,
                    open_calls,
                    successor_replies,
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
            super::answer_check::note_output(
                &mut runs,
                &mut changed_runs,
                &run_id,
                ordinal,
                &parsed,
            );
            rows.extend(parsed);
            attribution.push(Some(run_id));
        }
        let (rows, attribution) = (Some(rows), Some(attribution));
        if Box::pin(self.stop_busy_reminder_retry(
            (session_ref, &session, &host.id),
            guard,
            state,
            &runs,
            &unreadable_runs,
        ))
        .await?
        {
            return Ok(state);
        }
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
        // A pending run whose idle host reports an ended turn without a confirmed
        // landing, such as a Claude Code command or an unreadable journal.
        let mut unsent_runs = BTreeMap::new();
        let mut retire_refused = Vec::new();
        // The runs this pass ends with an error their host reported, rather than one the
        // runner made itself (a refused step, a failed relaunch): only such an error can
        // be the host's account of a request that failed for want of an account, which is
        // rebuilt from routing's answer below.
        let mut host_errors = BTreeMap::new();
        let mut paused_runs = BTreeMap::new();
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if state == host::HostState::Idle {
            for run in runs
                .iter()
                .filter(|r| r.lineage == session.lineage && r.state == "pending")
            {
                let Some(index) = sends.iter().position(|send| send.send_id == run.send_id) else {
                    continue;
                };
                let send = &sends[index];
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
                    let refusal =
                        self.host_for(&session)?
                            .refused_unsent(&session.key, &host.id, &delivery);
                    if let Some(error) = refusal {
                        unsent_runs.insert(
                            run.run_id.clone(),
                            (
                                host::TurnEnding::Failed(Box::new(error)),
                                Some((index, delivery)),
                            ),
                        );
                        continue;
                    }
                    // This host names no message until it confirms a landing. It can
                    // still report that the native turn ended.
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
                        tracing::warn!(target: "runner", session = %session.session, run = %run.run_id, ?ending, "the host's turn ended without a confirmed landing for the run's prompt; the run ends");
                        unsent_runs.insert(run.run_id.clone(), (ending, None));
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
                    tracing::warn!(target: "runner", session = %session.session, run = %run.run_id, message_id = %message, error = %error, "the host refused a run's prompt without storing it; the run ends with its error");
                    refused_runs.insert(run.run_id.clone(), super::read::host_error(&error));
                }
            }
        }
        for run in runs.iter_mut() {
            let Some(error) = refused_runs.remove(&run.run_id) else {
                continue;
            };
            run.state = "error".to_owned();
            run.error = Some(crate::neutral::media_refusal::run_error_wire(error));
            if let Some(original) = relay
                .as_deref()
                .and_then(|relay| self.routing_ending(relay, session_ref, run))
            {
                host_errors.insert(run.run_id.clone(), original);
            }
            run.ended_at = Some(now);
            changed_runs.insert(run.run_id.clone());
            session.last_activity = now;
            events.push(json!({"event": "run_ended", "run_id": run.run_id, "state": run.state}));
        }
        for run in runs.iter_mut() {
            let Some((ending, proof)) = unsent_runs.remove(&run.run_id) else {
                continue;
            };
            // A run whose model step the module refused before it was sent ends
            // with that refusal, whatever the host made of the refused step, as a started
            // run does.
            let never_sent = refusal_error
                .as_ref()
                .filter(|(run_id, error)| {
                    *run_id == run.run_id && super::steps::never_sent(&error.provider_code)
                })
                .map(|(_, error)| error.clone());
            let host_failed = proof.is_none()
                && matches!(ending, host::TurnEnding::Failed(_))
                && never_sent.is_none();
            if let Some((index, delivery)) = proof {
                mark_not_delivered(
                    &mut sends[index],
                    cortexkit_role_llm_runner::send::REASON_HOST_REFUSED,
                );
                changed_sends.push(index);
                retire_refused.push(delivery);
            }
            let interruption = if matches!(ending, host::TurnEnding::HostExited) {
                HOST_EXITED
            } else {
                HOST_INTERRUPTED
            };
            let (terminal, error) = match never_sent {
                Some(refused) => {
                    refusal_reported = true;
                    (cortexkit_role_llm_runner::run::states::ERROR, Some(refused))
                }
                None => unsent_ending(ending),
            };
            // A run its caller cancelled ends `cancelled`, as one whose turn started does.
            run.state = if run.cancel_requested {
                cortexkit_role_llm_runner::run::states::CANCELLED.to_owned()
            } else {
                terminal.to_owned()
            };
            run.error = error
                .filter(|_| !run.cancel_requested)
                .map(crate::neutral::media_refusal::run_error_wire);
            if let Some(original) = relay
                .as_deref()
                .filter(|_| host_failed)
                .and_then(|relay| self.routing_ending(relay, session_ref, run))
            {
                host_errors.insert(run.run_id.clone(), original);
            }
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
            let latest_user = turn_prompts
                .get(&run.run_id)
                .or_else(|| latest_users.get(&run.run_id))
                .map(String::as_str);
            // A run a person started on a head has no send and so no delivery; a host that
            // tells a turn's end by the run's newest prompt is still asked about it.
            if deliveries.is_empty() && latest_user.is_none() {
                continue;
            }
            let asked = self.host_for(&session)?.clone();
            let ending = if asked.turn_endings_local() {
                asked.local_turn_ending(&session.key, &host.id, &deliveries, latest_user)
            } else {
                #[cfg(any(test, feature = "test-seams"))]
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
        let mut superseded = Vec::new();
        let mut reminder_send = None;
        for run in runs
            .iter_mut()
            .filter(|r| r.lineage == session.lineage && r.state == "active")
        {
            if super::answer_check::delivering(run, &sends) {
                continue;
            }
            let start = starts
                .iter()
                .find(|(id, _)| *id == run.run_id)
                .map(|(_, ordinal)| *ordinal);
            let successor = successor_replies
                .iter()
                .filter(|(id, ordinal)| *id != run.run_id && start.is_some_and(|at| *ordinal > at))
                .min_by_key(|(_, ordinal)| *ordinal)
                .map(|(id, _)| id);
            let mut runner_made = false;
            let mut inferred_supersession = false;
            let host_ended = state == host::HostState::Ended;
            let ended = if host_ended && !seals_superseded {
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
                let later_started = successor.is_some()
                    || (!seals_superseded
                        && start.is_some_and(|s| {
                            starts.iter().any(|(id, i)| *id != run.run_id && *i > s)
                        }));
                let mine: Vec<&super::read::Row> = rows
                    .iter()
                    .zip(attribution)
                    .filter(|(row, a)| {
                        a.as_deref() == Some(run.run_id.as_str()) && !run.kept_cut_reply(&row.id)
                    })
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
                    let no_ending = !host_ended
                        && successor.is_none()
                        && !host_endings.contains_key(&run.run_id)
                        && idle_stall_ms.is_none();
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
                    // failed (`host_endings`). Once a serial host writes output for a
                    // different turn, it cannot retry the failed reply in the old turn.
                    // Pi can stop during backoff without storing an aborted reply. Its
                    // abort report outranks the failure that led to the retry.
                    let pi_aborted = session.harness == crate::runner::host::PI
                        && matches!(
                            host_endings.get(&run.run_id),
                            Some(host::TurnEnding::Interrupted)
                        );
                    // The host never retries a reply that was cut at the reasoning deadline,
                    // and it reports that turn as completed.
                    let deadline_cut = reply_outcome
                        .as_ref()
                        .and_then(|(_, error)| error.clone())
                        .filter(super::persistent::cut_the_reply);
                    let failed_reply_waits = ((retries_failed_replies
                        && successor.is_none()
                        && !host_ended
                        && deadline_cut.is_none())
                        || pi_aborted)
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
                        Some(found)
                            if state == host::HostState::Idle || host_ended || later_started =>
                        {
                            Some(found)
                        }
                        // A later run's start says only that this run's turn is over, not
                        // how it ended: a turn the host reports it failed ends with its
                        // error below, not `interrupted` as if the host had gone away.
                        None if !seals_superseded
                            && later_started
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
                        // The host reported how this turn ended. Take that evidence
                        // even if the session is busy again or has since exited.
                        reply
                            if (seals_superseded || reply.is_none())
                                && host_endings.contains_key(&run.run_id) =>
                        {
                            Some(match &host_endings[&run.run_id] {
                                host::TurnEnding::Completed if deadline_cut.is_some() => {
                                    ("error".to_owned(), deadline_cut.clone())
                                }
                                host::TurnEnding::Completed => ("completed".to_owned(), None),
                                host::TurnEnding::Interrupted | host::TurnEnding::HostExited => {
                                    ("interrupted".to_owned(), None)
                                }
                                host::TurnEnding::Failed(error) => {
                                    ("error".to_owned(), Some(error.as_ref().clone()))
                                }
                            })
                        }
                        // The serial host moved on, and this turn has no stored outcome
                        // or report. An unreadable reply may still contain its outcome.
                        None if successor.is_some() && !unreadable => {
                            inferred_supersession = true;
                            Some(("interrupted".to_owned(), None))
                        }
                        _ if host_ended => Some(("interrupted".to_owned(), None)),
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
            // A run whose step was refused before it was sent ends with that
            // refusal, whatever the host made of the refused step.
            let ended = match ended {
                Some(_)
                    if refusal_error.as_ref().is_some_and(|(run_id, error)| {
                        *run_id == run.run_id && super::steps::never_sent(&error.provider_code)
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
            let host_over = matches!(state, host::HostState::Idle | host::HostState::Ended);
            let ended = ended.or_else(|| run.reminder_retry_end(host_over));
            if let Some(mut ending) = ended {
                let fallback = self.reminder_failure(session_ref, run, &mut ending, host_over)?;
                let (terminal, error) = ending;
                if let Some(error) = error.as_ref().filter(|error| {
                    self.takes_mid_run_model()
                        && terminal == "error"
                        && !run.cancel_requested
                        && run.provisional_model_step().is_some()
                        && (runner_made && super::steps::never_sent(&error.provider_code)
                            || super::plan_pause::proved_model_refusal(&json!(error)))
                }) {
                    // This pass collected its run snapshot before a durable rollback.
                    // Do not write the stale ending or dispatch tools from it.
                    drop(guard.take());
                    Box::pin(self.reject_model_for(session_ref, &session.harness, run, error))
                        .await;
                    return Ok(host::HostState::Busy);
                }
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
                if run.state == "interrupted" && inferred_supersession {
                    run.reason = Some(SUPERSEDED_BY_NEW_RUN.to_owned());
                } else if run.state == "interrupted" {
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
                    .map(crate::neutral::media_refusal::run_error_wire);
                let blocked = successor.is_some()
                    || cut_runs.contains(&run.run_id)
                    || limit_stop.is_some_and(|stop| stop.run_id == run.run_id)
                    || max_steps.is_some_and(|max| {
                        completed_steps.get(&run.run_id).copied().unwrap_or(0) >= max
                    })
                    || open_calls.contains_key(&run.run_id)
                    || self.stops_everything(session_ref);
                if reminder_send.is_none() {
                    reminder_send =
                        self.check_answer(session_ref, &session, run, &sends, state, blocked, now)?;
                    if reminder_send.is_some() {
                        changed_runs.insert(run.run_id.clone());
                    }
                    if run.state == "active" {
                        continue;
                    }
                }
                if run.state == "error" {
                    if let Some(original) = relay
                        .as_deref()
                        .filter(|_| !runner_made)
                        .and_then(|relay| self.routing_ending(relay, session_ref, run))
                    {
                        host_errors.insert(run.run_id.clone(), original);
                    }
                    if successor.is_none()
                        && session.head_scope
                        && self.takes_plan_pauses()
                        && self.resume_after_restart()
                        && run
                            .error
                            .as_ref()
                            .is_some_and(super::plan_pause::usage_limit)
                    {
                        let reply = super::plan_pause::failed_reply(
                            &self.store,
                            session_ref,
                            run,
                            rows.as_deref().unwrap_or_default(),
                            attribution.as_deref().unwrap_or_default(),
                        )?;
                        let (mut restart, reply) =
                            self.plan_pause_at_failure(session_ref, &session, run, now, reply)?;
                        let pause = restart.plan_pause().expect("created a plan pause");
                        if now < pause.expiry() {
                            events.push(pause.event(&run.run_id));
                            run.state = "active".into();
                            let error =
                                host_errors.remove(&run.run_id).or_else(|| run.error.take());
                            restart.plan_mut().expect("created a plan pause").host_error =
                                error.clone();
                            run.restart = Some(restart);
                            run.error = None;
                            paused_runs.insert(run.run_id.clone(), (reply, error));
                            changed_runs.insert(run.run_id.clone());
                            session.last_activity = now;
                            continue;
                        }
                        run.error = Some(pause.error.clone());
                    }
                }
                run.ended_at = Some(fallback.unwrap_or(now));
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
                if run.reason.as_deref() == Some(SUPERSEDED_BY_NEW_RUN) {
                    event["reason"] = json!(SUPERSEDED_BY_NEW_RUN);
                }
                if let Some(detail) = &run.end_detail {
                    event["detail"] = detail.clone();
                }
                events.push(event);
                if let Some(successor) = successor {
                    superseded.push((run.run_id.clone(), successor.clone(), run.state.clone()));
                }
            }
        }
        // A pass may have released the session lock for host I/O while the updater began
        // stopping. Leave the affected runs for the holder's proven exit to settle.
        if self.host_drain_phase(&session) == Some(super::host_drain::Phase::Stopping) {
            return Ok(host::HostState::Unknown);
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
            if super::selected_turn::tagged(send) {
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
                scope: session.launch.scope.clone(),
                agent_id: send.agent_id.clone(),
                budget_hold: None,
                spend_checks: None,
                refuses_limit: send.refuses_limit,
                state: "pending".into(),
                reason: None,
                error: None,
                end_detail: None,
                causes: None,
                context_ceiling: None,
                calls: vec![],
                call_cursors: BTreeMap::new(),
                calls_lineage_changed: false,
                start_message: None,
                first_reply: None,
                steers: vec![],
                cancel_requested: false,
                stopped_by_person: false,
                started_at: None,
                ended_at: None,
                structured_output: None,
                structured_request: None,
                accepted_submits: Vec::new(),
                // Provisional, as for a send's run: landing fixes them from the plan in
                // effect as the run starts.
                rich_ui: super::rich_ui::for_start(&session),
                rich_ui_steps: Vec::new(),
                reply_method: None,
                reply_method_steps: Vec::new(),
                turn_end_stamp: None,
                reminded: None,
                answered: super::answer_check::Answered::starting(&session),
                route_decision_id: send.route_decision_id.clone(),
                requested_tier: super::service_tier::starting(send, &session),
                applied_tier: Default::default(),
                temperature: super::temperature::starting(send),
                persistent: send.persistent,
                routed_limits: None,
                model_change: None,
                model_boundaries: Vec::new(),
                model: send.model.clone(),
                effort_change_cache: None,
                cache: super::cache_policy::of_frozen(&session.frozen),
                hook_generation: session.hook_generation(),
                catalog: self.run_catalog_period(&session),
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
        event_order::ends_before_starts(&mut events, &superseded);
        #[cfg(feature = "runner-crash-hooks")]
        let terminal_written = events.iter().any(|e| e["event"] == "run_ended");
        // Outside relaunch, observation changes only activity, parking, and the two
        // relaunch-abort fields before the write. Don't serialize the rest of the
        // record twice just to decide whether an otherwise quiet pass needs to write.
        #[cfg(any(test, feature = "test-seams"))]
        let compare = super::tests_sweep_cost::work("observe session change comparison");
        let changed = !changed_sends.is_empty()
            || !changed_runs.is_empty()
            || !events.is_empty()
            || pi_reservation.is_some()
            || refusal_stale
            || observation_record_changed(&original, &session, relaunched);
        #[cfg(any(test, feature = "test-seams"))]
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
        let (length_refused, media_refused) = {
            let ended: BTreeSet<&str> = events
                .iter()
                .filter(|event| event["event"] == "run_ended")
                .filter_map(|event| event["run_id"].as_str())
                .collect();
            let mut ended_errors = runs
                .iter()
                .rev()
                .filter(|run| run.state == "error" && ended.contains(run.run_id.as_str()))
                .filter_map(|run| run.error.as_ref());
            let length = ended_errors
                .clone()
                .find_map(|error| super::compaction::length_refusal_of(Some(error)));
            // The Claude gateway already asks for a smaller view when it reads
            // the upstream refusal body.
            let media = if session.harness == crate::runner::host::CLAUDE_CODE {
                None
            } else {
                ended_errors.find_map(crate::neutral::media_refusal::of_run)
            };
            (length, media)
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
        let billing_change = if changed {
            let mut declared_before = Some(billing::declared_part(&original));
            // Held while the write below retires deliveries in the ledger, which keeps its
            // receipts in the same store: taken first, as every ledger change takes it before
            // the store's writer.
            let ledger = if retire.is_empty() && retire_refused.is_empty() {
                None
            } else {
                Some(self.ledger.lock().map_err(|_| "ledger mutex poisoned")?)
            };
            let mut retired = Vec::new();
            #[cfg(any(test, feature = "test-seams"))]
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
                for id in &retire_refused {
                    if !tx.delivery_receipt(&id.0)?.is_some_and(|receipt| {
                        receipt.state == ReceiptState::HandedToHost
                            && receipt.host_metadata.is_none()
                    }) {
                        // A landing since the host read takes precedence over refusal proof.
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
                    for id in &retire_refused {
                        retired.push(Box::new(tx.retire_refused(ledger, id, now)?));
                    }
                }
                if let Some(stored) = tx.session::<SessionRecord>()? {
                    declared_before = Some(billing::declared_part(&stored));
                    carry_concurrent_writes(&original, &stored, &mut session);
                }
                session.excluded_message_ids.extend(paused_runs.values().filter_map(|(reply, _)| reply.clone()));
                if events.iter().any(|event| event["event"] == "run_started") {
                    super::rich_ui::promote(&mut session);
                    for event in events
                        .iter_mut()
                        .filter(|event| event["event"] == "run_started")
                    {
                        let run_id = event["run_id"].as_str().expect("run start names a run");
                        if let Some(run) = runs.iter_mut().find(|run| run.run_id == run_id) {
                            run.rich_ui = super::rich_ui::of_frozen(&session.frozen);
                            run.reply_method = super::reply_method::for_start(&session);
                            run.turn_end_stamp = super::turn_end_stamp::Recorded::for_start(&session);
                            *event = run.started_event();
                        }
                    }
                }
                tx.put_session(&session, now)?;
                for index in &changed_sends {
                    tx.put_send(&sends[*index].send_id, &sends[*index])?;
                }
                if let Some(send) = &reminder_send {
                    tx.put_send(&send.send_id, send)?;
                }
                for (from, to) in &moved_uploads {
                    tx.copy_send_uploads(from, to)?;
                }
                for run in runs.iter().filter(|r| changed_runs.contains(&r.run_id)) {
                    let named = super::restart::with_open_calls(tx, run, now)?;
                    tx.put_run_state(&run.run_id, named.as_ref().unwrap_or(run))?;
                    if let Some(error) = host_errors.get(&run.run_id) {
                        tx.end_for_routing(&run.run_id, error.clone());
                    }
                    if let Some((_, error)) = paused_runs.get(&run.run_id) {
                        tx.plan_pause_for_routing(&run.run_id, now, error.clone())?;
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
                let antigravity = session.harness == crate::runner::host::ANTIGRAVITY;
                for event in events {
                    let started = antigravity && event["event"] == "run_started";
                    tx.event(event);
                    if started {
                        super::subscribe::release_held_starts(tx)?;
                    }
                }
                if let Some((index, mid)) = &pi_reservation {
                    let send = &sends[*index];
                    // Write the successor after the original run's end, but in the
                    // same transaction. No observer can settle the send in between.
                    let host_available = !session.parked && session.ended_reason.is_none();
                    reserved_pi_promotion = host_available
                        && Self::reserve_pi_promotion_in(tx, session_ref, &session, send, mid, now)?;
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
            #[cfg(any(test, feature = "test-seams"))]
            drop(write);
            drop(ledger);
            if !written {
                log_discarded_pi_promotions(session_ref, "commit_observation", &pi_promotions);
                if has_pi_promotion {
                    self.schedule_pi_promotion_follow_up(session_ref);
                }
                return Err(runs_changed(session_ref));
            }
            if !paused_runs.is_empty() {
                self.host_for(&session)?.plan_paused(&session.key, &host.id);
                self.plan_looks.now(session_ref);
            }
            if reminder_send.is_some() || !paused_runs.is_empty() {
                self.wake.notify_one();
            }
            for (earlier, successor, state) in superseded {
                if state == "completed" {
                    // Its turn was over, and the message waiting behind it began the next one
                    // before this pass saw the end.
                    tracing::debug!(target: "runner", session = session_ref, run = %earlier,
                        next_run = %successor, "a run ended with the next one already begun");
                    continue;
                }
                tracing::warn!(target: "runner", session = session_ref, run = %earlier,
                    next_run = %successor, %state, "ended an active run after its host wrote output for a newer turn");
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
            if let Some(over) = media_refused {
                self.media_refused(session_ref, over);
            }
            // The refusal this pass consumed takes the reason kept for it along.
            if let Some(consumed) = refusal
                .as_ref()
                .filter(|_| refusal_reported || refusal_stale)
            {
                self.forget_step_refusal_why(session_ref, consumed);
            }
            for notice in retired {
                notice.publish();
            }
            Some(declared_before)
        } else {
            None
        };
        if let Some(declared_before) = billing_change {
            self.publish_billing_change(declared_before, &session)
                .await?;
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
        } else if holder_full {
            self.host_waiting(
                session_ref,
                Some(thalamus_harness::ledger::not_forwarded_causes::HOLDER_FULL),
            )?;
        }
        if holder_managed
            && (starter_head.is_some()
                || self
                    .stalled_starters
                    .lock()
                    .unwrap()
                    .contains_key(session_ref))
        {
            if let Err(error) =
                Box::pin(self.check_stalled_starter(session_ref, guard, &session, &host.id, state))
                    .await
            {
                if !super::io_phase::stale(&error) {
                    tracing::warn!(target: "runner", session = session_ref, %error, "could not check a held starter's history and queue");
                }
            }
        }
        Ok(if reserved_pi_promotion {
            host::HostState::Busy
        } else {
            state
        })
    }

    /// One session's visit by [`Self::sweep`]: what every sweep did for each session, and
    /// what the session needs next. Also answers whether a media backfill step ran, which
    /// may have finished the backfill's pass.
    async fn sweep_visit(
        &self,
        session_ref: &str,
        listed: bool,
        stats: &mut SweepPassStats,
    ) -> (Next, bool) {
        stats.visited += 1;
        #[cfg(any(test, feature = "test-seams"))]
        let _cost = super::tests_sweep_cost::visit_cost(session_ref);
        #[cfg(any(test, feature = "test-seams"))]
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
        if self.store.cuts.gate.closed(session_ref) {
            let next = match Box::pin(self.visit_held_copy(session_ref)).await {
                None => Next::Gone,
                Some(true) => Next::At(None),
                Some(false) => Next::At(Some(self.now().saturating_add(UNTIMED_MS))),
            };
            return (next, false);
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
            stats.reason("now/locked");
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
            stats.reason("now/held");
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
        // A switch keeps its source frozen for undo. Retention can still release
        // that copy, but display and upload expiry cannot write to it.
        let moving = self.moves(session_ref).is_some();
        let display = if !moving && self.block_order_on(&session.harness) {
            match self.expire_ordered_display(session_ref, self.now()) {
                Ok(at) => Next::At(at),
                Err(error) => {
                    tracing::warn!(target: "thalamus-harness.display", session_ref, %error,
                        "could not retire expired pending block orders");
                    Next::Now
                }
            }
        } else {
            Next::At(None)
        };
        let upload_now = self.now();
        let looks = self.looks_for_upload_copies(session_ref, &session.harness);
        let uploads_due = self.store.snapshot(session_ref, |tx| {
            let left = looks && !tx.uploads_the_harness_has(&session.lineage, 1)?.is_empty();
            Ok((tx.has_expired_uploads(upload_now)?, left))
        });
        if matches!(uploads_due, Ok((_, true))) {
            self.found_upload_copies(session_ref);
        }
        if !moving && matches!(uploads_due, Ok((true, _))) {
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
                stats.reason("now/expiry_reload");
                return (Next::Now, false);
            };
            if session.expired_at.is_none() && self.expiry(session_ref, &session).is_none() {
                // A send started a new lifetime meanwhile; the next tick looks at it.
                stats.reason("now/expiry_changed");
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
        if moving {
            // A write or the periodic backstop revisits the chat after a thaw.
            // In particular, an idle host cannot be parked during the move.
            if self.now().saturating_sub(session.last_activity)
                >= WINDOW_KEPT_IDLE.as_millis() as u64
            {
                self.let_go_of_window(session_ref, &session).await;
            }
            let due = deadline
                .map(|at| self.expiry_visit(session_ref, at))
                .filter(|at| *at > self.now());
            return (Next::At(due), false);
        }
        if self.recovery_ready(session_ref).is_err() {
            stats.reason("now/recovery");
            return (Next::Now, false);
        }
        match self.end_switched_off(session_ref, &session.harness) {
            Ok(false) => {}
            Ok(true) => return (display, false),
            Err(error) => {
                tracing::warn!(target: "runner", session_ref, %error, "ending the work of a switched-off harness will retry");
                return (Next::At(Some(self.now().saturating_add(UNTIMED_MS))), false);
            }
        }
        let held = self.held(session_ref);
        let held_deadline = if held {
            match self.expire_held_sends(session_ref) {
                Ok(next) => Next::At(next),
                Err(error) => {
                    tracing::warn!(target: "runner", session_ref, %error, "expiring held sends will retry");
                    Next::Now
                }
            }
        } else {
            Next::At(None)
        };
        let mut state = self.sweep_work(session_ref, &session);
        if state.as_ref().is_ok_and(|work| work.plan_paused) {
            match self.look_at_plan_pause(session_ref, &mut _guard).await {
                Ok(Some(due)) => {
                    let _ = self
                        .park_if_idle_from(session_ref, &session, &mut _guard)
                        .await;
                    return (Next::At(Some(due)).and(display), false);
                }
                Ok(None) => state = self.sweep_work(session_ref, &session),
                Err(error) => {
                    tracing::warn!(target: "runner", session_ref, %error, "checking the account wait will retry");
                    return (Next::Now, false);
                }
            }
        }
        let spend_paused = state.as_ref().is_ok_and(|work| work.spend_paused);
        let probe_restart = spend_paused
            || self.resume_after_restart()
                && !state.as_ref().is_ok_and(|work| !work.waiting_for_restart);
        if probe_restart {
            // The snapshot is only a gate. The offer still checks the durable pause
            // under the session fence, including after releasing it to awaken a host.
            match self.try_restart_turn(session_ref, &mut _guard).await {
                Ok(true) if spend_paused => {
                    let due = self.schedule_spend_reask(session_ref).unwrap_or_else(|error| {
                        tracing::warn!(target: "budget", session_ref, %error, "could not schedule the spend re-ask");
                        Some(self.now().saturating_add(30_000))
                    });
                    return (Next::At(due).and(held_deadline), false);
                }
                Ok(true) if held => return (held_deadline.and(display), false),
                Ok(true) => {
                    stats.reason("now/restart");
                    return (Next::Now, false);
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(target: "runner", session_ref, %error, "resuming the cut step will retry");
                    stats.reason("now/restart_error");
                    return (Next::Now, false);
                }
            }
        }
        // Terminal user commands are deleted a day after they ended. Their time isn't
        // read here: the backstop pass deletes them at most one pass late. A command
        // still running keeps its session in `active`, for its pulls.
        if let Err(error) = self.poll_sweep_user_commands(session_ref, &session).await {
            tracing::warn!(target: "runner", ?error, "user command status pull will retry");
        }
        // A restart attempt can update run state; a command poll can settle an
        // invocation. With neither, the session fence keeps the first read current.
        if probe_restart || !state.as_ref().is_ok_and(|work| !work.commands) {
            state = self.sweep_work(session_ref, &session);
        }
        let work = state.as_ref().copied().unwrap_or_default();
        let (outstanding, commands) = (work.outstanding, work.commands);
        let unquiet = session.parked()
            && work.plan_look.is_none()
            && !work
                .quiescent
                .unwrap_or_else(|| self.quiescent(session_ref));
        if outstanding || unquiet {
            // A queued send is still outstanding, but only a foreground wake should
            // retry a relaunch that failed for good.
            if !held
                && session.parked()
                && !session
                    .relaunch_failure
                    .as_deref()
                    .is_some_and(super::recovery::Failure::is_permanent_reason)
                && self.awaken_guarded(session_ref, &mut _guard).await.is_err()
            {
                stats.reason("now/awaken");
                return (Next::Now, false);
            }
            stats.observed += 1;
            stats.observed_parked += usize::from(session.parked());
            stats.observed_outstanding += usize::from(outstanding);
            stats.observed_unquiet += usize::from(unquiet);
            self.observe_locked_inner(session_ref, &mut _guard, false)
                .await;
            // Observation releases the lock for host I/O and may change lifecycle facts.
            // Pass that fresh, narrow view to the idle check instead of rereading the full session record.
            session = match self.sweep_session(session_ref) {
                Ok(Some(session)) => session,
                Ok(None) => return (Next::Gone, false),
                Err(_) => {
                    stats.reason("now/observe_reload");
                    return (Next::Now, false);
                }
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
        // Likewise a session in which a read found a server fallback reply it may not
        // serve the facts of yet: one write raises its history version and marks it.
        self.serve_found_server_fallback(session_ref);
        let backfill = self.backfill_media(session_ref, &session).await;
        let cut = self.cut_work_pending(session_ref).unwrap_or(false);
        if cut {
            drop(_guard.take());
            let _ = self.prepare_window(session_ref).await;
        }
        let live = session.ended_reason.is_none();
        // A frozen session's held bodies wait for the freeze to lift (see `release_held`),
        // so they are no reason to visit it again at once.
        let released = session.content.is_none()
            || self.store.cuts.gate.check(session_ref).is_err()
            || self
                .released
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(session_ref);
        if state.is_err() || outstanding || unquiet || cut || (live && commands) || !released {
            for (reason, present) in [
                ("now/state_error", state.is_err()),
                ("now/outstanding", outstanding),
                ("now/unquiet", unquiet),
                ("now/cut", cut),
                ("now/commands", live && commands),
                ("now/release", !released),
            ] {
                if present {
                    stats.reason(reason);
                }
            }
            return (Next::Now, backfill == Next::Now);
        }
        let now = self.now();
        if now.saturating_sub(session.last_activity) >= WINDOW_KEPT_IDLE.as_millis() as u64 {
            self.let_go_of_window(session_ref, &session).await;
        }
        let reseal = self.reseal_next(session_ref, now);
        let change = self.change_visit(&session);
        let mut next = backfill
            .and(display)
            .and(reseal)
            .and(change)
            .and(held_deadline)
            .and(Next::At(work.send_expiry))
            .and(Next::At(work.plan_look));
        for (reason, need) in [
            ("now/media", backfill),
            ("now/reseal", reseal),
            ("now/change", change),
        ] {
            if need == Next::Now {
                stats.reason(reason);
            }
        }
        if let Some(deadline) = deadline {
            next = next.and(Next::At(Some(self.expiry_visit(session_ref, deadline))));
        }
        // `park_if_idle` stops an idle private host once the session has been quiet for
        // the idle wait; a host event since moves that time on, and an early visit only
        // finds it again. Past it, the host wasn't idle yet: ask again each tick.
        // While a message waits for the plan, its unstarted run keeps the host.
        let may_stop = !session.parked() && live && session.host.is_some();
        let stop = (may_stop && work.plan_look.is_none())
            .then(|| self.idle_stop(session_ref, &session.harness, session.head()))
            .flatten();
        if let Some(stop) = stop {
            next = next.and(
                match self.idle_wait_ends(session_ref, session.last_activity, stop) {
                    Some(ends) => Next::At(Some(ends)),
                    None => {
                        stats.reason("now/idle_wait");
                        Next::Now
                    }
                },
            );
        }
        (next, backfill == Next::Now)
    }

    /// Only poll for sends an observation can advance. Live runs already get polled,
    /// including when a send is queued behind one. With no live run, an unchosen
    /// ordered send can start one via `idle_start`, but a steer needs a run and a
    /// ride needs a model request carrying a tool result. Neither comes from polling
    /// an idle session. Observation records its delivery choice before handoff, so
    /// chosen and legacy deliveries still need polling: a visit can offer or retry
    /// them, fold a host receipt, or requeue a steer whose run ended.
    /// An otherwise waiting send with an expiry needs observation only when it's due.
    fn sweep_work(
        &self,
        session_ref: &str,
        session: &super::sweep::SweepSession,
    ) -> Result<SweepWork, Error> {
        use cortexkit_role_llm_runner::delivery_order::Mode;

        let now = self.now();
        self.store.snapshot(session_ref, |tx| {
            let runs: Vec<RunRecord> = tx.live_runs_on(&session.lineage)?;
            let sends: Vec<SendRecord> = tx.live_sends_on(&session.lineage)?;
            let mut outstanding = !tx.deferred_interrupts()?.is_empty()
                || runs
                    .iter()
                    .any(|r| r.lineage == session.lineage && !r.terminal());
            let mut boundary_sends = BTreeSet::new();
            let mut send_expiry = None;
            let mut describe = None;
            if !outstanding {
                for send in &sends {
                    // The live-send index includes accepted pending deliveries and
                    // deliveries with a reconciliation deadline on this lineage.
                    let Some(order) = send.ordered.as_ref().filter(|order| {
                        send.delivery.is_empty()
                            && send.reconcile_deadline_ms.is_none()
                            && order.landed_as.is_none()
                            && !order.staged
                    }) else {
                        outstanding = true;
                        break;
                    };
                    if !order.withdraw_requested {
                        let starts = order.modes.contains(&Mode::IdleStart)
                            && super::delivery::choose(
                                order,
                                false,
                                false,
                                false,
                                describe.get_or_insert_with(|| {
                                    self.delivery_describe(&session.harness)
                                }),
                            ) == Some(Mode::IdleStart);
                        if starts || order.expires_at_ms.is_some_and(|at| now >= at) {
                            outstanding = true;
                            break;
                        }
                        if let Some(at) = order.expires_at_ms {
                            send_expiry =
                                Some(send_expiry.map_or(at, |earliest: u64| earliest.min(at)));
                        }
                    }
                    if session.parked() {
                        boundary_sends.insert(send.send_id.as_str());
                    }
                }
            }
            let plan_look = if outstanding && tx.deferred_interrupts()?.is_empty() {
                self.next_plan_look(tx, &runs)?
            } else {
                None
            };
            outstanding &= plan_look.is_none();
            let commands = tx.commands_pending()?;
            let quiescent = if session.parked() {
                self.cut_work_pending(session_ref).ok().and_then(|cut| {
                    if cut {
                        Some(false)
                    } else {
                        Self::quiescent_in(tx, commands, &boundary_sends).ok()
                    }
                })
            } else {
                None
            };
            Ok(SweepWork {
                outstanding,
                send_expiry,
                commands,
                quiescent,
                waiting_for_restart: runs.iter().any(RunRecord::is_waiting_for_restart),
                spend_paused: runs.iter().any(RunRecord::is_spend_paused),
                plan_paused: runs.iter().any(RunRecord::is_plan_paused),
                plan_look,
            })
        })
    }

    /// What a pending plan change, or a flush, needs from the sweep. A visit applies one at
    /// its idle check (`park_if_idle`, then `apply_change`) only on a host that takes
    /// changes outside a run's start: there a flush, or a change that is due, is visited on
    /// each tick until it applies. A change not yet due gets no visit. A host that installs
    /// a change only at its next run's start (`run_start_surface`) takes it there, so a
    /// visit can do nothing for it and none is asked for.
    fn change_visit(&self, session: &super::sweep::SweepSession) -> Next {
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
        // A pending change waits for a reconcile point however long that takes, and a
        // visit can't make one: only a model request or the owner's flush can.
        if session.change_due() {
            return Next::Now;
        }
        Next::At(None)
    }

    /// Have the next sweep visit `session_ref` whatever its due time, for tests on the
    /// real clock that check what a visit does without waiting out a minute's retry.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn sweep_visits_next(&self, session_ref: &str) {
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
        // A frozen session refuses every store write: one being moved, or the source of a
        // committed harness move, which stays unchanged so the move can be undone. Its
        // bodies wait, and a visit after the freeze lifts releases them.
        if !session.has_content
            || self.store.cuts.gate.check(session_ref).is_err()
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
            let mut beside = sweep_tick::Beside::default();
            loop {
                let _ = tokio::time::timeout(WATCH_INTERVAL, wake.notified()).await;
                let Some(runner) = runner.upgrade() else {
                    return;
                };
                runner.sweep_beside(&mut beside).await;
            }
        })
    }
}

use std::collections::BTreeSet;

pub(super) fn pending_ordered_run(
    session: &SessionRecord,
    send: &SendRecord,
    catalog: Option<super::catalog_trust::Held>,
) -> RunRecord {
    RunRecord {
        held_calls: Vec::new(),
        restart: None,
        tag_rendered: session.render_tags,
        directives: send.directives.clone().unwrap_or_default(),
        run_id: send.run_id.clone(),
        lineage: session.lineage.clone(),
        send_id: send.send_id.clone(),
        scope: session.launch.scope.clone(),
        agent_id: send.agent_id.clone(),
        budget_hold: None,
        spend_checks: None,
        refuses_limit: send.refuses_limit,
        state: "pending".into(),
        reason: None,
        error: None,
        end_detail: None,
        causes: None,
        context_ceiling: None,
        calls: vec![],
        call_cursors: BTreeMap::new(),
        calls_lineage_changed: false,
        start_message: None,
        first_reply: None,
        steers: vec![],
        cancel_requested: false,
        stopped_by_person: false,
        started_at: None,
        ended_at: None,
        structured_output: None,
        structured_request: send.structured_request.clone(),
        accepted_submits: Vec::new(),
        // Provisional: landing fixes the stamp and cache from the plan in effect at start.
        rich_ui: super::rich_ui::for_start(session),
        rich_ui_steps: Vec::new(),
        reply_method: None,
        reply_method_steps: Vec::new(),
        turn_end_stamp: None,
        reminded: None,
        answered: super::answer_check::Answered::starting(session),
        route_decision_id: send.route_decision_id.clone(),
        requested_tier: super::service_tier::starting(send, session),
        applied_tier: Default::default(),
        temperature: super::temperature::starting(send),
        persistent: send.persistent,
        routed_limits: None,
        model_change: None,
        model_boundaries: Vec::new(),
        model: send.model.clone(),
        effort_change_cache: None,
        cache: super::cache_policy::of_frozen(&session.frozen),
        hook_generation: session.hook_generation(),
        catalog,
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
/// How long an idle session's window is kept in memory after its last read.
const WINDOW_KEPT_IDLE: std::time::Duration = std::time::Duration::from_secs(2 * 60 * 60);
/// When a visit can't tell when a session next has something to do, it is visited again
/// this many milliseconds on, a backstop pass's length.
const UNTIMED_MS: u64 = 60_000;

#[derive(Clone, Copy, Default)]
struct SweepWork {
    outstanding: bool,
    send_expiry: Option<u64>,
    commands: bool,
    quiescent: Option<bool>,
    waiting_for_restart: bool,
    spend_paused: bool,
    plan_paused: bool,
    /// The session has nothing to do but to wait for its plan, until this time.
    plan_look: Option<u64>,
}

#[derive(Default)]
pub(super) struct SweepPassStats {
    visited: usize,
    observed: usize,
    observed_parked: usize,
    observed_outstanding: usize,
    observed_unquiet: usize,
    now: usize,
    // A visit may have more than one reason to run again.
    now_reasons: BTreeMap<&'static str, usize>,
}

impl SweepPassStats {
    fn reason(&mut self, reason: &'static str) {
        *self.now_reasons.entry(reason).or_default() += 1;
        #[cfg(any(test, feature = "test-seams"))]
        super::tests_sweep_cost::count(reason, 1);
    }

    fn merge(&mut self, tick: Self) {
        self.visited += tick.visited;
        self.observed += tick.observed;
        self.observed_parked += tick.observed_parked;
        self.observed_outstanding += tick.observed_outstanding;
        self.observed_unquiet += tick.observed_unquiet;
        self.now += tick.now;
        for (reason, count) in tick.now_reasons {
            *self.now_reasons.entry(reason).or_default() += count;
        }
    }
}

/// What a sweep's visit found a session to need next ([`Runner::sweep`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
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
