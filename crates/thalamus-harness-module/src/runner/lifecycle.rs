//! Private-host parking and the idle-run watchdog. Neither timer runs on a model step.
use super::*;

const IDLE_MS: u64 = 60_000;
const RUN_IDLE_MS: u64 = 300_000;

pub(super) struct Lifecycle {
    idle_ms: u64,
    run_idle_ms: u64,
    sessions: Mutex<BTreeMap<String, Activity>>,
}

#[derive(Default)]
struct Activity {
    event_at: u64,
    version: u64,
    entries: u64,
    idle_since: Option<u64>,
    /// A dead step was retired with the host idle, and the host hasn't been busy since:
    /// its loop for the open run is over, so the run's stall is due now, not after the
    /// idle backstop's wait. Messages the module takes in afterwards (catching up on what
    /// the host stored before the step died) don't revive the loop; only a busy host does.
    dead_step: bool,
}

impl Lifecycle {
    pub(super) fn from_env() -> Result<Self, Error> {
        fn setting(name: &str, default: u64) -> Result<u64, Error> {
            match std::env::var(name) {
                Ok(value) => value.parse::<u64>().ok().filter(|n| *n > 0).ok_or_else(|| {
                    format!("{name} must be a positive number of milliseconds").into()
                }),
                Err(std::env::VarError::NotPresent) => Ok(default),
                Err(error) => Err(error.into()),
            }
        }
        Ok(Self {
            idle_ms: setting("THALAMUS_OPENCODE_IDLE_MS", IDLE_MS)?,
            run_idle_ms: setting("THALAMUS_OPENCODE_RUN_IDLE_MS", RUN_IDLE_MS)?,
            sessions: Mutex::new(BTreeMap::new()),
        })
    }
}

impl Runner {
    /// Events already delivered off-step reset the watchdog, including streaming deltas.
    pub(super) fn host_activity(&self, reference: &str) {
        let mut sessions = self
            .lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let activity = sessions.entry(reference.into()).or_default();
        activity.event_at = self.now();
        activity.idle_since = None;
    }

    pub(super) fn idle_run_due(
        &self,
        reference: &str,
        session: &SessionRecord,
        state: host::HostState,
    ) -> Option<u64> {
        let now = self.now();
        // History versions change on rewrites, not appends. The stored entry count
        // also records progress when the independent display-event queue is late.
        let entries = match self
            .store
            .snapshot(reference, |tx| tx.entry_catalog(&session.lineage))
        {
            Ok(catalog) => catalog.entry_count,
            Err(_) => {
                self.host_activity(reference);
                return None;
            }
        };
        let mut sessions = self
            .lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let activity = sessions.entry(reference.into()).or_default();
        if activity.version != session.history_version || activity.entries != entries {
            activity.version = session.history_version;
            activity.entries = entries;
            activity.event_at = now;
            activity.idle_since = None;
        }
        if state != host::HostState::Idle {
            activity.idle_since = None;
            if state == host::HostState::Busy {
                activity.dead_step = false;
            }
            return None;
        }
        let since = *activity.idle_since.get_or_insert(now);
        let stall_ms = now.saturating_sub(since.max(activity.event_at).max(session.last_activity));
        (activity.dead_step || stall_ms >= self.lifecycle.run_idle_ms).then_some(stall_ms)
    }

    /// A dead step was retired on an idle host: a still-open run will get no further step
    /// from it, so the next stall check ends that run without the idle backstop's wait,
    /// unless the host has been busy since.
    pub(super) fn dead_step_retired(&self, reference: &str) {
        let mut sessions = self
            .lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        sessions.entry(reference.into()).or_default().dead_step = true;
    }

    pub(super) fn forget_host_activity(&self, reference: &str) {
        self.lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(reference);
    }

    /// Late proof attempts are diagnostics, never a rewrite of a terminal answer.
    /// A send has no general terminal timestamp, so its lateness is unknown unless
    /// its run ended or its recorded expiry supplies that timestamp.
    /// Returns true when the proof must be ignored.
    pub(super) fn late_landing_proof(
        &self,
        tx: &store::Tx<'_>,
        reference: &str,
        send: &SendRecord,
        owner: &str,
        now: u64,
    ) -> rusqlite::Result<bool> {
        let run: Option<RunRecord> = tx.run_state(owner)?;
        // A proof can name a different run, but delayed evidence must not move
        // work out of the send's already-ended run.
        let bound: Option<RunRecord> = if !send.run_id.is_empty() && send.run_id != owner {
            tx.run_state(&send.run_id)?
        } else {
            None
        };
        let ended = bound
            .as_ref()
            .filter(|run| run.terminal())
            .or_else(|| run.as_ref().filter(|run| run.terminal()));
        let send_ended = send.state != SendState::Accepted
            || send.delivered.as_ref().is_some_and(|delivered| {
                delivered.is_delivered()
                    || (delivered.r#as == "unknown" && send.reconcile_deadline_ms.is_none())
            });
        if !send_ended && ended.is_none() {
            return Ok(false);
        }
        let ended_at = ended.and_then(|run| run.ended_at).or_else(|| {
            if send.state == SendState::Expired {
                send.ordered.as_ref().and_then(|order| order.expires_at_ms)
            } else {
                None
            }
        });
        let late_ms = ended_at.map(|at| now.saturating_sub(at));
        self.late_landing_proofs
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let owner = ended.map_or(owner, |run| run.run_id.as_str());
        if let Some(late_ms) = late_ms {
            tracing::warn!(target: "runner", reason = "late_landing_proof_for_ended_run",
                session = reference, run = owner, send_id = %send.send_id,
                late_ms = late_ms, late_ms_known = true, "late landing proof ignored");
        } else {
            tracing::warn!(target: "runner", reason = "late_landing_proof_for_ended_run",
                session = reference, run = owner, send_id = %send.send_id,
                late_ms_known = false, "late landing proof ignored");
        }
        Ok(true)
    }

    /// Acquire the mutation lock so first-need crash reconciliation uses the same
    /// guarded I/O path as watcher and native-history awakening.
    pub(super) async fn awaken(&self, reference: &str) -> Result<Option<SessionRecord>, Refusal> {
        let mut guard = Some(self.lock(reference).await);
        self.awaken_guarded(reference, &mut guard).await
    }

    /// Resume the host without discarding its result for unrelated window or transport updates.
    /// Merge only the resumed host fields into the current session after I/O.
    pub(super) async fn awaken_for_read(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Option<SessionRecord>, Refusal> {
        let Some(mut session) = self.readable_snapshot(reference)? else {
            return Ok(None);
        };
        if session.parked && session.ended_reason.is_none() {
            let previous = session.clone();
            self.host_uncaptured(reference)?;
            drop(guard.take());
            let resumed = self.relaunch(reference, &mut session).await;
            *guard = Some(self.lock(reference).await);
            let Some(mut current) = self.readable_snapshot(reference)? else {
                return Ok(None);
            };
            if !current.parked || current.ended_reason.is_some() {
                self.finish_parked_recovery(reference, &mut current, guard)
                    .await?;
                return Ok(Some(current));
            }
            if current.lineage_no != previous.lineage_no
                || current.launches != previous.launches
                || current.host.as_ref().map(|h| &h.id) != previous.host.as_ref().map(|h| &h.id)
            {
                return Err(Refusal::transient("session host changed; retry"));
            }
            if let Err(failure) = resumed {
                if failure.permanent {
                    tracing::warn!(target: "runner", reason = %failure.reason, session_ref = reference,
                        "a relaunch failed for good; the session is ended");
                    current.ended_reason = Some(failure.reason.clone());
                    self.store
                        .write(reference, |tx| tx.put_session(&current, self.now()))?;
                    return Err(Refusal::new("session_ended", &failure.reason, None));
                }
                return Err(Refusal::transient("parked host could not be resumed"));
            }
            current.host = session.host;
            current.host_model = session.host_model;
            current.launches = session.launches;
            current.parked = false;
            current.last_activity = self.now();
            self.store
                .write(reference, |tx| tx.put_session(&current, self.now()))?;
            session = current;
        }
        self.finish_parked_recovery(reference, &mut session, guard)
            .await?;
        self.host_activity(reference);
        Ok(Some(session))
    }

    pub(super) async fn awaken_guarded(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<Option<SessionRecord>, Refusal> {
        let Some(mut session) = self.session(reference)? else {
            return Ok(None);
        };
        if session.parked
            && session.ended_reason.is_none()
            && session.expired_at.is_none()
            && self.expiry(reference, &session).is_none()
        {
            self.host_uncaptured(reference)?;
            if let Err(failure) = self
                .session_io_identity(reference, guard, self.relaunch(reference, &mut session))
                .await?
            {
                if failure.permanent {
                    tracing::warn!(target: "runner", reason = %failure.reason, session_ref = reference,
                        "a relaunch failed for good; the session is ended");
                    session.ended_reason = Some(failure.reason.clone());
                    self.store
                        .write(reference, |tx| tx.put_session(&session, self.now()))?;
                    return Err(Refusal::new("session_ended", &failure.reason, None));
                }
                return Err(Refusal::transient("parked host could not be resumed"));
            }
            session.parked = false;
            session.last_activity = self.now();
            self.store
                .write(reference, |tx| tx.put_session(&session, self.now()))?;
        }
        self.finish_parked_recovery(reference, &mut session, guard)
            .await?;
        self.host_activity(reference);
        Ok(Some(session))
    }

    pub(super) async fn finish_parked_recovery(
        &self,
        reference: &str,
        session: &mut SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        if session.parked_recovery && !session.parked && session.ended_reason.is_none() {
            self.seal_cut(reference, session, guard).await?;
            *session = self
                .store
                .write(reference, |tx| tx.clear_parked_recovery())?
                .ok_or("session vanished during crash reconciliation")?;
        }
        Ok(())
    }

    /// Only durable window and run metadata can authorize skipping a relaunch.
    /// Missing or unreadable evidence keeps the ordinary eager recovery path.
    pub(super) fn quiescent(&self, reference: &str) -> bool {
        let proven = || -> Result<bool, Error> {
            if self.cut_work_pending(reference)? {
                return Ok(false);
            }
            self.store.snapshot(reference, |tx| {
                let no_entries = |value: &Value| {
                    value.is_null() || value.as_object().is_some_and(|entries| entries.is_empty())
                };
                let (_, transport) = tx.transport()?;
                let runs: Vec<super::read::RunMeta> = tx.run_summaries()?;
                let restored = tx
                    .session::<Value>()?
                    .is_some_and(|session| session["restore_recovery"] == true);
                Ok(!restored
                    && transport.is_object()
                    && transport["ingest_error"].is_null()
                    && transport["refusal"].is_null()
                    && tx.window_is_open()?
                    && !tx.window_session_is_legacy()?
                    && runs.iter().all(|run| {
                        matches!(
                            run.state.as_str(),
                            "completed"
                                | "interrupted"
                                | "cancelled"
                                | "error"
                                | "max_steps"
                                | "context_ceiling"
                                | "retracted"
                        ) && run.held_calls.is_empty()
                    })
                    && !tx.has_unsettled_sends()?
                    && !tx.commands_pending()?
                    && tx.live_source_mids()?.is_empty()
                    && tx.pending_call_mids()?.is_empty()
                    && tx.prepared_cut::<Value>()?.is_none()
                    && no_entries(&transport["native_pending"])
                    && no_entries(&transport["live_controls"])
                    && transport["cut_ready"] != true)
            })
        };
        proven().unwrap_or(false)
    }

    pub(super) fn cut_work_pending(&self, reference: &str) -> Result<bool, Error> {
        if self
            .preparing_cuts
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(reference)
        {
            return Ok(true);
        }
        if let Some(compaction) = self.compaction() {
            if compaction.marker_due(reference)?.is_some()
                || compaction
                    .engine(reference)?
                    .pending()
                    .is_some_and(|(_, cut)| cut.is_some())
            {
                return Ok(true);
            }
        }
        self.store
            .snapshot(reference, |tx| Ok(tx.prepared_cut::<Value>()?.is_some()))
    }

    /// Stop only the manager's owned launch, keeping native data and runner
    /// records intact. A failed stop leaves the session eligible for recovery.
    pub(super) async fn park_quiescent(
        &self,
        reference: &str,
        session: &mut SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
        recovering: bool,
    ) -> Result<bool, Error> {
        // A head's host is the one a person attaches to; it is never stopped for idling.
        if session.parked || session.head || session.host.is_none() || !self.quiescent(reference) {
            return Ok(false);
        }
        if !self
            .session_io(reference, guard, self.host.held_calls(&session.key))
            .await?
            .is_empty()
            || !self.quiescent(reference)
        {
            return Ok(false);
        }
        let runner = self.self_ref.upgrade().ok_or("runner is shutting down")?;
        let reference_owned = reference.to_owned();
        let owned_guard = guard.take().ok_or("parking needs a guarded session")?;
        let stopping = session.clone();
        // Stop is the destructive transition: keep this session's guard through
        // its outcome write. An owned task keeps that fence if its waiter is cancelled.
        let operation = tokio::spawn(async move {
            use futures_util::FutureExt;
            let host = stopping.host.as_ref().expect("host checked above");
            let stopped = std::panic::AssertUnwindSafe(runner.host.stop(&stopping.key, &host.id))
                .catch_unwind()
                .await;
            let result: Result<bool, Error> = async {
                match stopped {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => return Err(error),
                    Err(_) => return Err("private host stop panicked".into()),
                }
                if !runner.quiescent(&reference_owned) {
                    return Err(
                        super::recovery::Failure::transient("host_cleanup_unavailable").into(),
                    );
                }
                let preparing = runner
                    .preparing_cuts
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if preparing.contains(&reference_owned) {
                    return Err(
                        super::recovery::Failure::transient("host_cleanup_unavailable").into(),
                    );
                }
                runner
                    .store
                    .write(&reference_owned, |tx| {
                        tx.set_parking_flags(true, recovering)
                    })?
                    .ok_or("session vanished during parking")?;
                runner.forget_host_activity(&reference_owned);
                Ok(true)
            }
            .await;
            if result.is_err() {
                // A failed or superseded stop cannot be treated as a live host.
                let _ = runner
                    .store
                    .write(&reference_owned, |tx| tx.set_parking_flags(false, true));
                let unavailable: Error =
                    super::recovery::Failure::transient("host_cleanup_unavailable").into();
                runner.defer_recovery(&reference_owned, &unavailable);
            }
            (owned_guard, result)
        });
        let result = match operation.await {
            Ok((returned_guard, result)) => {
                *guard = Some(returned_guard);
                result
            }
            Err(_) => {
                *guard = Some(self.lock(reference).await);
                let _ = self
                    .store
                    .write(reference, |tx| tx.set_parking_flags(false, true));
                let unavailable: Error =
                    super::recovery::Failure::transient("host_cleanup_unavailable").into();
                self.defer_recovery(reference, &unavailable);
                Err(unavailable)
            }
        };
        if let Some(current) = self
            .store
            .snapshot(reference, |tx| tx.session::<SessionRecord>())?
        {
            *session = current;
        }
        result
    }

    /// A watcher-only check over indexed live records and the bounded transport
    /// state, never the transcript or the list of historical runs and deliveries.
    pub(super) async fn park_if_idle(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<(), Error> {
        let Some(mut session) = self
            .store
            .snapshot(reference, |tx| tx.session::<SessionRecord>())?
        else {
            return Ok(());
        };
        // An owner's change waiting for a run boundary applies at the first idle check,
        // heads included, and before this session could be parked. Boxed, so its restart
        // path doesn't enlarge every idle check's future.
        if session.change.pending.is_some() || session.change.flush_requested {
            Box::pin(self.apply_change(reference, guard)).await?;
            let Some(current) = self
                .store
                .snapshot(reference, |tx| tx.session::<SessionRecord>())?
            else {
                return Ok(());
            };
            session = current;
        }
        if session.parked
            || session.head
            || session.ended_reason.is_some()
            || session.host.is_none()
        {
            return Ok(());
        }
        let event_at = self
            .lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(reference)
            .map_or(0, |activity| activity.event_at);
        if self
            .now()
            .saturating_sub(session.last_activity.max(event_at))
            < self.lifecycle.idle_ms
        {
            return Ok(());
        }
        let pending = self.store.snapshot(reference, |tx| {
            let runs: Vec<RunRecord> = tx.live_runs()?;
            let sends: Vec<SendRecord> = tx.live_sends()?;
            let (_, transport) = tx.transport()?;
            Ok(runs
                .iter()
                .any(|run| run.lineage == session.lineage && !run.terminal())
                || sends.iter().any(|send| {
                    send.lineage == session.lineage
                        && send.state == SendState::Accepted
                        && (send.delivered.as_ref().is_none_or(|d| d.r#as == "pending")
                            || send.reconcile_deadline_ms.is_some())
                })
                || transport["native_pending"]
                    .as_object()
                    .is_some_and(|m| !m.is_empty())
                || tx.commands_pending()?)
        })?;
        if !pending
            && matches!(
                self.session_io(
                    reference,
                    guard,
                    self.host
                        .state(&session.key, &session.host.as_ref().unwrap().id)
                )
                .await?,
                Ok((host::HostState::Idle, _))
            )
        {
            self.park_quiescent(reference, &mut session, guard, false)
                .await?;
        }
        Ok(())
    }
}
