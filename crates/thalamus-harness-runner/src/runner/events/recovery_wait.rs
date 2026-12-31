//! The recovery of the sessions that a start finds: when it runs, and who waits for it.
use super::*;

impl Runner {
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
}
