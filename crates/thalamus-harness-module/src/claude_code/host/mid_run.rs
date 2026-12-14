//! Mid-run plan apply on Claude Code: the riding test the gateway's own cache markers
//! give, and the apply itself (llm-runner §10.2).

impl super::ClaudeCodeHost {
    /// A later request of a session's run that keeps no cached history from the run's
    /// earlier requests applies the session's pending plan change (llm-runner §10.2). The
    /// gateway places its own cache markers: at the end of the settled history before the
    /// run's starting message, and on the newest message. So a new view whose first
    /// change comes before the run's starting message leaves neither prefix cached, and a
    /// proven cache expiry leaves none at all. The runner makes the change durable; its
    /// tools go on the process's tool lane as a run's first request puts them
    /// ([`Self::install_in_request`]). The change applies at the newest of `entries` (the
    /// request's history entries, newest first) that the runner has stored, once the
    /// session file's newest rows are taken in.
    /// `Ok(true)` when a change applied.
    pub(crate) async fn apply_mid_run(
        &self,
        session_ref: &str,
        history: Option<&crate::neutral::session::HistoryChange>,
        cache_expired: bool,
        view_version: Option<u64>,
        entries: &[String],
    ) -> Result<bool, crate::runner::Refusal> {
        let Some(runner) = self.runner() else {
            return Ok(false);
        };
        let Some(session) = self.by_reference(session_ref) else {
            return Ok(false);
        };
        let riding = if cache_expired {
            Some(crate::runner::Riding::CacheExpired)
        } else {
            let before_run_start = |history: &crate::neutral::session::HistoryChange| {
                history.from_first
                    || history.first_ordinal.is_some_and(|first| {
                        runner
                            .run_start_ordinal(session_ref)
                            .ok()
                            .flatten()
                            .is_some_and(|start| first < start)
                    })
            };
            history
                .is_some_and(before_run_start)
                .then_some(crate::runner::Riding::History)
        };
        let view = match view_version {
            Some(version) if runner.pending_new_view(session_ref, version)? => {
                Some(crate::runner::Riding::View(version))
            }
            _ => None,
        };
        if riding.is_none() && view.is_none() {
            return Ok(false);
        }
        let Some(run) = runner.active_run_id(session_ref) else {
            return Ok(false);
        };
        // Claude Code writes a reply to its file before the runner takes it in, so the
        // newest entries are taken in first when the runner doesn't hold the newest yet.
        if let Some(newest) = entries.first() {
            if runner.stored_entry_ordinal(session_ref, newest)?.is_none() {
                session.mark(|_| {});
                self.sync(&session).await;
            }
        }
        let mut stored = None;
        for mid in entries {
            if runner.stored_entry_ordinal(session_ref, mid)?.is_some() {
                stored = Some(mid);
                break;
            }
        }
        let Some(newest) = stored else {
            return Ok(false);
        };
        for riding in [view, riding].into_iter().flatten() {
            if let Some(applied) = runner
                .apply_mid_run(session_ref, &run, newest, riding)
                .await?
            {
                self.install_in_request(&session, &applied.surface["tools"]);
                tracing::info!(target: "claude_code", session = %session_ref, run_id = %run,
                    generation = applied.generation, ?riding,
                    "a pending plan change applied; the request renders under it");
                return Ok(true);
            }
        }
        Ok(false)
    }
}
