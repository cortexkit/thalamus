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
        let sealing = self.seal_shutdown_runs(None);
        tokio::time::timeout(SHUTDOWN_SEAL_BUDGET, sealing).await?
    }

    /// [`Runner::shutdown`] for the sessions of one harness only. A restart that keeps
    /// OpenCode 2 and hosted Pi seals Claude Code's active runs here; the sessions on
    /// the held hosts are left open.
    pub async fn shutdown_harness(&self, harness: &str) -> Result<(), Error> {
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
            // A move freezes only idle sources. Leave their state untouched, and
            // keep a new freeze from racing the seal while observation drops the lock.
            let Ok(_activity) = self
                .store
                .cuts
                .gate
                .enter(&session_ref, crate::agent_data::freeze::Work::Write)
            else {
                continue;
            };
            self.observe_locked(&session_ref, &mut _guard).await;
            let now = self.now();
            let unstarted = self.cut_before_start(&session_ref)?;
            self.store.write(&session_ref, |tx| {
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
}
