//! Startup recovery: bringing each session that was mid-delivery or mid-run when the
//! previous module instance stopped back in step with its host, before the session
//! takes new sends.
use super::*;

/// The recovery failure reason for a session frozen by a move still in progress, or whose
/// harness data are still being brought back.
const MOVE_IN_PROGRESS: &str = "session_moving";

/// The recovery failure reason for a session whose host is being started
/// ([`Runner::host_starting`]).
const HOST_STARTING: &str = "host_starting";

/// Whether recovery failed for `reason`.
fn failed_for(error: &Error, reason: &str) -> bool {
    error
        .downcast_ref::<crate::runner::recovery::Failure>()
        .is_some_and(|failure| failure.reason == reason)
}

impl Runner {
    /// Recover the pending sessions that are due, a few at a time. It waits for each one's
    /// lock and host, so the watcher runs it beside its ticks. A caller that finds a pass
    /// under way leaves the work to it. Answers whether it tried any session.
    pub(super) async fn recover_pending(&self) -> Result<bool, Error> {
        use futures_util::{stream::FuturesUnordered, StreamExt};
        {
            let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
            if state.running {
                // The pass takes in the sessions that have come due since it began.
                self.recovery_priority.notify_one();
                return Ok(false);
            }
            state.running = true;
        }
        let _pass = RecoveryPass(self);
        let scan = self
            .recovery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .scan_needed();
        if scan {
            let refs = self.store.session_refs()?;
            let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
            state.pending.extend(refs);
            state.scan = RecoveryScan::Complete;
            drop(state);
            self.recovery_changed.notify_waiters();
        }
        // Where the pass's walk over pending sessions stopped ([`Recovery::next_candidate`]).
        let mut cursor: Option<String> = None;
        let mut jobs = FuturesUnordered::new();
        let mut tried = false;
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
                        .next_candidate(&waiting, cursor.as_ref(), tokio::time::Instant::now());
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
                let asked_for = {
                    let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
                    let Recovery {
                        priority, pending, ..
                    } = &mut *state;
                    let asked_for = priority.contains(&session_ref);
                    priority.retain(|key| key != &session_ref && pending.contains(key));
                    state.active.insert(session_ref.clone());
                    asked_for
                };
                tried = true;
                jobs.push(async move {
                    let result = self.recover_session(&session_ref).await;
                    (session_ref, asked_for, result)
                });
            }
            if jobs.is_empty() && queue_deadline.is_none() {
                break;
            }
            let (session_ref, asked_for, result) = tokio::select! {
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
                if failed_for(&error, HOST_STARTING) {
                    // It stays pending without a retry of its own: `host_started` makes it due.
                    if asked_for {
                        let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
                        // The start can be over already.
                        if state.awaits_start.contains(&session_ref) {
                            state.asked_for.push(session_ref);
                        } else {
                            state.priority.push_back(session_ref);
                        }
                    }
                    continue;
                }
                self.defer_recovery(&session_ref, &error);
                if failed_for(&error, MOVE_IN_PROGRESS) {
                    tracing::debug!(target: "runner", session_ref = %session_ref,
                        "session recovery waits for the session's move, or for its harness data");
                } else {
                    tracing::warn!(target: "runner", reason = "session_recovery_failed", session_ref = %session_ref, error = %error, "session recovery will retry from the watcher");
                }
            } else {
                let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
                state.pending.remove(&session_ref);
                state.retries.remove(&session_ref);
            }
            self.recovery_changed.notify_waiters();
        }
        Ok(tried)
    }

    /// Whether the session's host is still being started. The passes then leave the session
    /// alone until [`Self::host_started`].
    fn awaits_host_start(&self, session_ref: &str, session: &SessionRecord) -> bool {
        let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
        let starting = state.starting.iter().any(|host| host.runs(session));
        if starting {
            state.awaits_start.insert(session_ref.to_owned());
        }
        starting
    }

    /// Recover a session whose harness data came back, without the pause that its earlier
    /// tries earned. A scan that is still to come takes the session anyway.
    pub(in crate::runner) fn recover_again(&self, session_ref: &str) {
        {
            let mut state = self.recovery.lock().unwrap_or_else(|p| p.into_inner());
            if state.scan != RecoveryScan::Complete {
                return;
            }
            state.pending.insert(session_ref.to_owned());
            state.retries.remove(session_ref);
        }
        self.recovery_changed.notify_waiters();
        self.recovery_priority.notify_one();
        self.wake.notify_one();
    }

    /// Intake can add message records while recovery reads the host without the session
    /// lock. Start again from the new records before deferring to the watcher; a host
    /// that keeps changing, or any other failure, still uses the watcher's backoff.
    pub(in crate::runner) async fn recover_session(&self, session_ref: &str) -> Result<(), Error> {
        for attempt in 0..3 {
            match self.recover_session_once(session_ref).await {
                Err(error) if super::io_phase::stale(&error) && attempt < 2 => continue,
                result => {
                    let cleared = self.finish_recovery_send_waits(session_ref);
                    return result.and(cleared);
                }
            }
        }
        unreachable!("the last recovery attempt returns its result")
    }

    /// Commit the informational record before host I/O, releasing the session lock for
    /// each host call and checking the records again when it returns.
    pub(super) async fn recover_session_once(&self, session_ref: &str) -> Result<(), Error> {
        let mut _guard = Some(self.lock(session_ref).await);
        // The destination now owns the chat. Leave the source session frozen for
        // rollback instead of trying to resume it on its former host.
        if self.is_committed_move_freeze(session_ref)? {
            return Ok(());
        }
        // A move still in progress freezes the session, and the freeze refuses every
        // write recovery would make, so nothing is read or tried until the move ends.
        // The retry stays pending; an aborted move resumes the session at it. So does a
        // chat whose harness data are still being brought back.
        if self.has_moving_index(session_ref) {
            return Err(Box::new(crate::runner::recovery::Failure::transient(
                MOVE_IN_PROGRESS,
            )));
        }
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
        self.store
            .write(session_ref, |tx| tx.prune_stored_live_calls())?;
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
        // The start of a new process first ends what the one before left open, which
        // everything below goes by.
        if self.awaits_host_start(session_ref, &session) {
            return Err(super::recovery::Failure::transient(HOST_STARTING).into());
        }
        if self.resume_after_restart() {
            if matches!(
                session.harness.as_str(),
                crate::runner::host::CLAUDE_CODE | crate::runner::host::ANTIGRAVITY
            ) {
                // These hosts send their requests through a gateway that died with the old
                // module. Unlike a held host's, a request in flight cannot survive.
                self.seal_session_restart_locked(session_ref, RUNNER_CRASH)?;
            }
            self.settle_restart_wait(session_ref, session.relaunch_failure.as_deref())?;
        }
        // Nothing is left to recover before the person switches the harness on again, which
        // starts the module anew. The chat can be read and followed meanwhile.
        if self.end_switched_off(session_ref, &session.harness)? {
            return Ok(());
        }
        // Without a host here, a message that waits is told so once its time is over.
        if let Some(cause) = self.no_host_cause(&session.harness) {
            self.host_waiting(session_ref, Some(cause))?;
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
                if !unhanded.is_empty() {
                    self.mark_recovering_sends(tx, &session)?;
                }
                tx.event(json!({"event":"resume", "replays":"stored_transcript_and_receipts",
                    "redoes":{"host_admission":session.launch.native_id, "unhanded_sends":unhanded}, "indeterminate":indeterminate}));
                Ok(())
            })?;
        if self.mode == super::super::RunnerMode::Personal {
            // The module cannot relaunch the person's app. Each host's tool handler
            // takes up open provider calls without waiting for the app to reconnect.
            return Ok(());
        }
        if self
            .park_quiescent(session_ref, &mut session, &mut _guard, true)
            .await?
        {
            return Ok(());
        }
        let _folder_gate = if self.follows_folder() {
            // A run that already reached its host stays on its launch directory. An
            // idle program that starts again has the same folder rule as a new run.
            use super::super::follows_folder::FolderStart;
            let gate = self
                .send_mutex(session_ref)
                .try_lock_owned()
                .map_err(|_| super::recovery::Failure::transient("send_gate_busy"))?;
            if session.launch.scope.is_some()
                && self
                    .can_change_folder(session_ref, &session)
                    .map_err(|refusal| super::recovery::Failure::transient(&refusal.code))?
            {
                let folder =
                    Box::pin(self.prepare_workdir(session_ref, &mut _guard, None, &session, false))
                        .await
                        .map_err(|refusal| super::recovery::Failure::transient(&refusal.code))?;
                match folder {
                    FolderStart::Ready(Some(placed)) => session = *placed,
                    FolderStart::Ended => {
                        return Err(super::recovery::Failure::transient("scope_ended").into())
                    }
                    FolderStart::Unknown => {
                        return Err(
                            super::recovery::Failure::transient("scope_folder_unknown").into()
                        )
                    }
                    FolderStart::Ready(None) | FolderStart::NoRule | FolderStart::Waiting => {}
                }
            }
            Some(gate)
        } else {
            None
        };
        if self
            .host_for(&session)?
            .holder_managed(session.content.as_ref())
        {
            return self
                .recover_held_session(session_ref, session, &mut _guard, _folder_gate.is_some())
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
        self.publish_billing_change(Some(declared_before), &session)
            .await?;
        if session.parked_recovery {
            self.store
                .write(session_ref, |tx| tx.clear_parked_recovery())?
                .ok_or("session vanished during crash reconciliation")?;
        }
        self.recover_structured_submit(session_ref, &session, &mut _guard)
            .await?;
        self.observe_inner(session_ref, true, &mut _guard, _folder_gate.is_some())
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
    pub(super) async fn recover_held_session(
        &self,
        session_ref: &str,
        mut session: SessionRecord,
        guard: &mut Option<super::session_lock::SessionGuard>,
        holds_send_gate: bool,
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
                    self.publish_billing_change(Some(billing::declared_part(&read)), &written)
                        .await?;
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
        if let Err(error) = self
            .observe_inner(session_ref, false, guard, holds_send_gate)
            .await
        {
            tracing::info!(target: "runner", session_ref, %error,
                "a held session's first observation after the restart runs again later");
        }
        // A held session a restored store moved to a new history line is recovered now, so its
        // next use has nothing left to take in first.
        if session.restore_recovery {
            self.store
                .write(session_ref, |tx| tx.clear_restore_recovery())?;
        }
        Ok(())
    }

    /// Whether the lineage's newest reply asked for tool results the host hasn't sent yet
    /// ([`super::tool_result::due`]). The reply is read from the harness with no store
    /// connection held, and kept for the next read of it. `Ok(None)` when the harness
    /// can't serve it right now: unreachable, or holding a copy that no longer matches the
    /// digest the runner stored it under. The caller holds the session's lock, which a
    /// read the harness must answer releases ([`Runner::fill_bodies_unlocked`]); the error
    /// is that read finding the session changed meanwhile.
    pub(super) async fn newest_reply_due(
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
}
