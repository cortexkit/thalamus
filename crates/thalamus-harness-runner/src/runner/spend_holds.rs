use super::*;
use crate::routing::{PlacedHold, Relay, SelectionFence};
use std::time::Duration;

#[cfg(test)]
mod tests;

pub(super) struct ReleaseWorker(tokio::task::JoinHandle<()>);

impl Drop for ReleaseWorker {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Runner {
    /// Apply only a live routing answer, not a local replay or cached choice. An absent
    /// hold on a successful live answer is different from not asking routing at all.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_selection(
        &self,
        session: &str,
        run: &str,
        scope: Option<&crate::management::SessionScope>,
        next: Option<&PlacedHold>,
        credential: Option<&str>,
        limits: Option<run_params::ModelLimits<'_>>,
        fence: Option<SelectionFence>,
    ) -> Result<Option<u64>, crate::Error> {
        let revision = fence.map(|fence| fence.revision);
        let side = fence.is_some_and(|fence| fence.side);
        if next.is_none() && limits.is_none() {
            if credential.is_none() {
                return Ok(Some(0));
            }
            // Read after routing answers, so a concurrently installed hold is not
            // missed. With no hold or limits to record, the run needs no write.
            let fast = self.store.snapshot(session, |tx| {
                let current = match revision {
                    Some(revision) => match self.spend_current(tx, run, revision)? {
                        Ok(current) => Some(current),
                        Err(_) => return Ok(Some(None)),
                    },
                    None => tx.run_state::<RunRecord>(run)?,
                };
                Ok(match current {
                    Some(current) if !side && current.budget_hold.is_some() => None,
                    Some(current) => Some(Some(current.spend_revision())),
                    None => Some(Some(0)),
                })
            })?;
            if let Some(result) = fast {
                return Ok(result);
            }
        }
        self.store.write(session, |tx| {
            let current: Option<RunRecord> = tx.run_state(run)?;
            let live = if let Some(revision) = revision {
                self.spend_current(tx, run, revision)?.is_ok()
            } else {
                let session = tx.session::<SessionRecord>()?;
                current.as_ref().is_some_and(|current| {
                    !current.terminal()
                        && !current.cancel_requested
                        && !current.is_spend_paused()
                        && session
                            .as_ref()
                            .is_some_and(|session| session.lineage == current.lineage)
                })
            };
            let owns = |hold: &PlacedHold| {
                current
                    .as_ref()
                    .and_then(|current| current.budget_hold.as_ref())
                    .is_some_and(|owned| owned.hold_id == hold.hold_id)
            };
            // Title and summary traffic can use another account. Its reservation is not
            // the main run's reservation, and its credential must not supersede a main check.
            if side && live && credential.is_some() {
                if let Some(incidental) = next.filter(|hold| !owns(hold)) {
                    tx.owe_budget_release(incidental, scope)?;
                }
                // Older plugins can omit the main-step marker even on requests for
                // the run's model. Freeze the limits only if the models match.
                if let (Some(mut current), Some(limits)) = (current, limits) {
                    let limits = limits.for_run(&current);
                    if current.freeze_routed_limits(limits) {
                        tx.put_run_state(run, &current)?;
                    }
                }
                return Ok(revision);
            }
            let Some(credential) = credential.filter(|_| live) else {
                if let Some(losing) = next.filter(|hold| !owns(hold)) {
                    tx.owe_budget_release(losing, scope)?;
                }
                return Ok(None);
            };
            let mut current = current.expect("the live run was read in this transaction");
            let hold_changed = install_selection_hold(tx, &mut current, next, credential)?;
            let limits = limits.and_then(|limits| limits.for_run(&current));
            let limits_changed = current.freeze_routed_limits(limits);
            if hold_changed || limits_changed {
                tx.put_run_state(run, &current)?;
            }
            Ok(Some(current.spend_revision()))
        })
    }

    pub fn start_budget_release_worker(&self, relay: Arc<Relay>) {
        self.budget_release_worker.get_or_init(|| {
            let store = self.store.clone();
            let clock = self.clock.clone();
            ReleaseWorker(tokio::spawn(async move {
                loop {
                    let wait = match release_once(&store, &relay, &clock).await {
                        Ok(wait) => wait,
                        Err(error) => {
                            tracing::warn!(target: "budget", %error, "could not process a pending budget release");
                            Some(Duration::from_secs(30))
                        }
                    };
                    if let Some(wait) = wait {
                        tokio::select! {
                            _ = tokio::time::sleep(wait) => {},
                            _ = store.budget_release_wake.notified() => {},
                        }
                    } else {
                        store.budget_release_wake.notified().await;
                    }
                }
            }))
        });
    }
}

pub(super) fn install_selection_hold(
    tx: &store::Tx<'_>,
    run: &mut RunRecord,
    next: Option<&PlacedHold>,
    credential: &str,
) -> rusqlite::Result<bool> {
    if run.budget_hold.is_none() && next.is_none() {
        return Ok(false);
    }
    let keep = next
        .zip(run.budget_hold.as_ref())
        .is_some_and(|(next, current)| next.hold_id == current.hold_id);
    if !keep {
        if let Some(replaced) = &run.budget_hold {
            tx.owe_budget_release(replaced, run.scope.as_ref())?;
        }
        run.budget_hold = next.cloned();
    }
    let checks = run.spend_checks.get_or_insert_with(Default::default);
    if keep && checks.credential_id.as_deref() == Some(credential) {
        return Ok(false);
    }
    checks.revision = checks
        .revision
        .checked_add(1)
        .ok_or(rusqlite::Error::InvalidQuery)?;
    checks.credential_id = run.budget_hold.as_ref().map(|_| credential.to_owned());
    Ok(true)
}

/// No session lock or store writer is held across owner discovery, route opening or the reply.
async fn release_once(
    store: &Store,
    relay: &Relay,
    clock: &Clock,
) -> Result<Option<Duration>, crate::Error> {
    let reader = store.clone();
    let Some(work) = tokio::task::spawn_blocking(move || reader.next_budget_release()).await??
    else {
        return Ok(None);
    };
    let now = clock();
    if work.due_ms > now {
        let wait = (work.due_ms - now).min(crate::routing::WALL_CLOCK_LOOK_MS);
        return Ok(Some(Duration::from_millis(wait)));
    }
    let remaining = Duration::from_millis(work.expires_at_ms.saturating_sub(now));
    let answered = !remaining.is_zero()
        && relay
            .release_budget_hold(
                work.scope.as_ref(),
                &work.hold_id,
                work.ended_run_id.as_deref(),
                remaining,
            )
            .await;
    let store = store.clone();
    let now = clock();
    tokio::task::spawn_blocking(move || store.settle_budget_release(&work, answered, now))
        .await??;
    Ok(Some(Duration::ZERO))
}
