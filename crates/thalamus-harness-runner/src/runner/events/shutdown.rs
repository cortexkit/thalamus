//! Sealing a session's active runs when the module stops, so a restart finds each one
//! cut at a known step instead of guessing from the host.
use super::*;

impl Runner {
    /// Seal unfinished runs before the module tears down its hosts. If teardown is
    /// killed before the shutdown write commits, startup recovery records a crash instead.
    /// A run still waiting for its prompt to reach the host stays pending: the module's
    /// delivery ledger keeps that prompt queued across the restart, and the run starts
    /// when it lands, or ends when the host gives the prompt up. A run whose prompt
    /// Antigravity was given is sealed too ([`Runner::cut_before_start`]).
    pub async fn shutdown(&self) -> Result<(), Error> {
        self.fence_restart_triggers();
        self.stop_history_intakes();
        let sealing = self.seal_shutdown_runs(None);
        tokio::time::timeout(SHUTDOWN_SEAL_BUDGET, sealing).await?
    }

    /// [`Runner::shutdown`] for a restart that keeps the held hosts: only the sessions whose
    /// host stops with the module all the same ([`host::Host::ends_with_module`]) are
    /// sealed. The sessions on the hosts that go on are left open.
    pub async fn shutdown_ending_hosts(&self) -> Result<(), Error> {
        self.fence_restart_triggers();
        self.stop_history_intakes();
        let ending: std::collections::BTreeSet<&str> = self
            .hosts
            .iter()
            .filter(|(_, host)| host.ends_with_module())
            .map(|(harness, _)| harness.as_str())
            .collect();
        let sealing = self.seal_shutdown_runs(Some(&ending));
        tokio::time::timeout(SHUTDOWN_SEAL_BUDGET, sealing).await?
    }

    /// Seal the active runs of every session, or with `only`, of these harnesses' sessions.
    /// A session that can't be sealed doesn't keep the others from it; the first failure is
    /// the answer.
    async fn seal_shutdown_runs(
        &self,
        only: Option<&std::collections::BTreeSet<&str>>,
    ) -> Result<(), Error> {
        let mut failed = None;
        let mut sealed = Vec::new();
        for session_ref in self.store.session_refs()? {
            match self.seal_at_shutdown(&session_ref, only).await {
                Ok(true) => sealed.push(session_ref),
                Ok(false) => {}
                Err(error) => {
                    failed.get_or_insert(error);
                }
            }
        }
        // Only once every cut is recorded: ending one idle session's process can take the
        // rest of the budget.
        for session_ref in sealed {
            if let Err(error) = self.park_at_shutdown(&session_ref).await {
                failed.get_or_insert(error);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Seal the active runs of `session_ref`. `false` when `only` leaves its harness out, or
    /// a move holds the session.
    async fn seal_at_shutdown(
        &self,
        session_ref: &str,
        only: Option<&std::collections::BTreeSet<&str>>,
    ) -> Result<bool, Error> {
        if let Some(only) = only {
            let record = self.store.snapshot(session_ref, |tx| {
                tx.session_projection::<(String, serde::de::IgnoredAny)>(&[
                    "$.harness",
                    "$.lineage",
                ])
            })?;
            if record.is_none_or(|(harness, _)| !only.contains(harness.as_str())) {
                return Ok(false);
            }
        }
        let mut _guard = Some(self.lock(session_ref).await);
        // A move freezes only idle sources. Leave their state untouched, and
        // keep a new freeze from racing the seal while observation drops the lock.
        let Ok(_activity) = self
            .store
            .cuts
            .gate
            .enter(session_ref, crate::agent_data::freeze::Work::Write)
        else {
            return Ok(false);
        };
        self.observe_locked(session_ref, &mut _guard).await;
        let now = self.now();
        let unstarted = self.cut_before_start(session_ref)?;
        self.store.write(session_ref, |tx| {
            // The current lineage's runs the host took, found by their summaries. Only
            // a run being sealed is read with its calls, so the seal's budget isn't
            // spent reading every run the session ever had.
            for live in tx.live_runs::<RunRecord>()? {
                if (live.state == "active" || unstarted.contains(&live.run_id))
                    && !live.is_spend_paused()
                {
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
        self.publish_restart_wait(session_ref)?;
        Ok(true)
    }

    /// End the process of a sealed session that has nothing left to do.
    async fn park_at_shutdown(&self, session_ref: &str) -> Result<(), Error> {
        let mut guard = Some(self.lock(session_ref).await);
        let Ok(_activity) = self
            .store
            .cuts
            .gate
            .enter(session_ref, crate::agent_data::freeze::Work::Write)
        else {
            return Ok(());
        };
        if let Some(mut session) = self
            .store
            .snapshot(session_ref, |tx| tx.session::<SessionRecord>())?
        {
            if session.ended_reason.is_none() && !session.parked {
                self.park_quiescent(session_ref, &mut session, &mut guard, true)
                    .await?;
            }
        }
        Ok(())
    }
}
