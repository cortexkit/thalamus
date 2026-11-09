//! Ending the runs of a host a holder keeps (`crate::holder`), from that host's own
//! evidence alone.
//!
//! A run on a holder-managed host ends only from the host: its own turn ending (the
//! runner's observation, as for every host), the holder's `exit` notice, the holder's loss
//! together with the host proven gone, or a module start finding every process the
//! holder recorded proven gone. Never from a module clock, and never while the host's
//! state is unknown: an Unknown host keeps its runs open. Each ending here sets the run
//! `interrupted` with one of a closed set of reasons, and writes its `run_ended` in the
//! same transaction.
//!
//! The reasons are llm-runner's open `reason` string (CONTRACT §6.5 allows a runner's own
//! values): `host_exited` is llm-runner's own; `holder_lost`, `keeper_lost` and
//! `host_gone_at_start` are this runner's.
use super::*;
use crate::holder::record::ExitReason;

/// The holder's link closed and its recorded pid and start time are proven gone, and so is
/// the host's: the keeper stopped the host as its holder died.
pub(crate) const HOLDER_LOST: &str = "holder_lost";
/// The keeper died on its own; the holder stopped the host it no longer parents.
pub(crate) const KEEPER_LOST: &str = "keeper_lost";
/// A module start found every process of the host's holder proven gone, with no recorded
/// end that says more: the daemon's containment kill, or the holder's own orphan stop.
pub(crate) const HOST_GONE_AT_START: &str = "host_gone_at_start";

/// The reason a run ends with when its host ended as the holder recorded or reported
/// `exit`. `stopped` is a fenced stop this module's own stop sent once it had sealed the
/// runs `runner_shutdown`; a run that seal didn't reach (its time ran out) ends the same
/// way. No recorded reason (a containment kill) and `orphan_stop` both mean no instance
/// was there to see the host go.
pub(crate) fn reason_of(exit: Option<ExitReason>) -> &'static str {
    match exit {
        Some(ExitReason::HostExited) => HOST_EXITED,
        Some(ExitReason::KeeperLost) => KEEPER_LOST,
        Some(ExitReason::Stopped) => RUNNER_SHUTDOWN,
        Some(ExitReason::OrphanStop) | None => HOST_GONE_AT_START,
    }
}

/// Which sessions run on one held host.
#[derive(Clone, Debug)]
pub(crate) enum HeldHost {
    /// The shared OpenCode 2 server: every OpenCode 2 session.
    Opencode2,
    /// A hosted Pi head: the Pi sessions whose entries live in this session file.
    PiHead(std::path::PathBuf),
}

impl HeldHost {
    fn runs(&self, session: &SessionRecord) -> bool {
        match self {
            Self::Opencode2 => session.harness == crate::opencode2::HARNESS,
            Self::PiHead(file) => {
                session.harness == crate::pi_head::HARNESS
                    && matches!(
                        &session.content,
                        Some(store::harness_content::ContentLocator::Pi { file: held, .. })
                            if same_file(held, file)
                    )
            }
        }
    }
}

/// Whether `a` and `b` name one file: the extension reports the path Pi opened, and the
/// holder records the path the module launched Pi with, which may reach it another way.
fn same_file(a: &std::path::Path, b: &std::path::Path) -> bool {
    a == b
        || std::fs::canonicalize(a)
            .ok()
            .is_some_and(|a| std::fs::canonicalize(b).is_ok_and(|b| a == b))
}

impl Runner {
    /// End every run on `host` that its host had taken (`active` or `paused`; a run whose
    /// prompt never reached the host stays `pending`, and its prompt lands on the next
    /// host) as `interrupted` with `reason`, each with its `run_ended`. Answers the runs
    /// ended. Only the runs change: the session's record is written as the store holds
    /// it, since the host's end changes none of its members.
    pub(crate) async fn end_held_runs(
        &self,
        host: &HeldHost,
        reason: &str,
    ) -> Result<Vec<String>, Error> {
        let mut ended = Vec::new();
        for session_ref in self.store.session_refs()? {
            let Some(read) = self
                .store
                .snapshot(&session_ref, |tx| tx.session::<SessionRecord>())?
                .filter(|session| host.runs(session))
            else {
                continue;
            };
            let _guard = self.lock(&session_ref).await;
            let now = self.now();
            // An empty patch: the runs change inside the write, the record not at all.
            let written = self.write_patch(
                &session_ref,
                &record_patch::RecordPatch::between(&read, &read),
                |tx, session| {
                    let mut ended = Vec::new();
                    if !host.runs(session) {
                        return Ok(ended);
                    }
                    for mut run in tx.runs::<RunRecord>()? {
                        if run.lineage != session.lineage
                            || run.terminal()
                            || run.state == "pending"
                        {
                            continue;
                        }
                        run.state = "interrupted".into();
                        run.reason = Some(reason.to_owned());
                        run.ended_at = Some(now);
                        tx.put_run(&run.run_id, &run)?;
                        tx.event(json!({"event": "run_ended", "run_id": run.run_id,
                            "state": run.state, "reason": run.reason}));
                        ended.push(run.run_id);
                    }
                    Ok(ended)
                },
            )?;
            if let Some((_, runs)) = written {
                if !runs.is_empty() {
                    self.dispatched_calls.forget(&session_ref);
                    tracing::warn!(target: "runner", session_ref, reason, runs = ?runs,
                        "the runs on an ended held host end interrupted");
                }
                ended.extend(runs);
            }
        }
        Ok(ended)
    }
}
