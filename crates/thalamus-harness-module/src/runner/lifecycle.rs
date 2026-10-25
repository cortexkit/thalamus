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
    idle_since: Option<u64>,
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
        let mut sessions = self
            .lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let activity = sessions.entry(reference.into()).or_default();
        if activity.version != session.history_version {
            activity.version = session.history_version;
            activity.event_at = now;
            activity.idle_since = None;
        }
        if state != host::HostState::Idle {
            activity.idle_since = None;
            return None;
        }
        let since = *activity.idle_since.get_or_insert(now);
        let stall_ms = now.saturating_sub(since.max(activity.event_at).max(session.last_activity));
        (stall_ms >= self.lifecycle.run_idle_ms).then_some(stall_ms)
    }

    pub(super) fn forget_host_activity(&self, reference: &str) {
        self.lifecycle
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(reference);
    }

    /// Callers hold the session lock. Relaunch alone is intentional: crash recovery
    /// seals unfinished work, whereas a parked session has lost no runner records.
    pub(super) async fn awaken(&self, reference: &str) -> Result<Option<SessionRecord>, Refusal> {
        let Some(mut session) = self.session(reference)? else {
            return Ok(None);
        };
        if session.parked && session.ended_reason.is_none() && session.expired_at.is_none() {
            if let Err(failure) = self.relaunch(reference, &mut session).await {
                if failure.permanent {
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
        self.host_activity(reference);
        Ok(Some(session))
    }

    /// Only the manager's owned launch is stopped; native data and runner records
    /// stay intact. A failed supervisor stop leaves the session eligible for retry.
    pub(super) async fn park(
        &self,
        reference: &str,
        session: &mut SessionRecord,
    ) -> Result<(), Error> {
        let Some(host) = session.host.as_ref() else {
            return Ok(());
        };
        self.host.stop(&session.key, &host.id).await?;
        session.parked = true;
        self.store
            .write(reference, |tx| tx.put_session(session, self.now()))?;
        self.forget_host_activity(reference);
        Ok(())
    }

    /// A watcher-only check over indexed live records and the bounded transport
    /// state, never the transcript or the list of historical runs and deliveries.
    pub(super) async fn park_if_idle(&self, reference: &str) -> Result<(), Error> {
        let Some(mut session) = self
            .store
            .snapshot(reference, |tx| tx.session::<SessionRecord>())?
        else {
            return Ok(());
        };
        if session.parked || session.ended_reason.is_some() || session.host.is_none() {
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
                self.host
                    .state(&session.key, &session.host.as_ref().unwrap().id)
                    .await,
                Ok((host::HostState::Idle, _))
            )
        {
            self.park(reference, &mut session).await?;
        }
        Ok(())
    }
}
