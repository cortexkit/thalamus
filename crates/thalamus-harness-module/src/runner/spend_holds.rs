use super::*;
use crate::routing::{PlacedHold, Relay};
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
    pub(crate) fn record_selection_hold(
        &self,
        session: &str,
        run: &str,
        scope: Option<&crate::management::SessionScope>,
        next: Option<&PlacedHold>,
        chosen: bool,
    ) -> Result<bool, crate::Error> {
        if next.is_none() {
            if !chosen {
                return Ok(true);
            }
            // Read after routing answers, so a concurrently installed hold is not
            // missed. Subscriptions never enter the writer for this update.
            let current = self
                .store
                .snapshot(session, |tx| tx.run_state::<RunRecord>(run))?;
            if current.is_none_or(|current| current.budget_hold.is_none()) {
                return Ok(true);
            }
        }
        self.store.write(session, |tx| {
            let current = tx.run_state::<RunRecord>(run)?;
            let session = tx.session::<SessionRecord>()?;
            let live = current.as_ref().is_some_and(|current| {
                !current.terminal()
                    && !current.cancel_requested
                    && session
                        .as_ref()
                        .is_some_and(|session| session.lineage == current.lineage)
            });
            let owns = |hold: &PlacedHold| {
                current
                    .as_ref()
                    .and_then(|current| current.budget_hold.as_ref())
                    .is_some_and(|owned| owned.hold_id == hold.hold_id)
            };
            if !live || !chosen {
                if let Some(losing) = next.filter(|hold| !owns(hold)) {
                    tx.owe_budget_release(losing, scope)?;
                }
                return Ok(live);
            }
            if next.is_some_and(owns) {
                return Ok(true);
            }
            let mut current = current.expect("the live run was read in this transaction");
            if current.budget_hold.is_none() && next.is_none() {
                return Ok(true);
            }
            if let Some(replaced) = &current.budget_hold {
                tx.owe_budget_release(replaced, current.scope.as_ref())?;
            }
            current.budget_hold = next.cloned();
            tx.put_run_state(&current.run_id, &current)?;
            Ok(true)
        })
    }

    pub(crate) fn start_budget_release_worker(&self, relay: Arc<Relay>) {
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
        return Ok(Some(Duration::from_millis(work.due_ms - now)));
    }
    let remaining = Duration::from_millis(work.expires_at_ms.saturating_sub(now));
    let answered = !remaining.is_zero()
        && relay
            .release_budget_hold(work.scope.as_ref(), &work.hold_id, remaining)
            .await;
    let store = store.clone();
    let now = clock();
    tokio::task::spawn_blocking(move || store.settle_budget_release(&work, answered, now))
        .await??;
    Ok(Some(Duration::ZERO))
}
