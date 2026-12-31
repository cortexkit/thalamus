use super::*;
use crate::routing::{PlacedHold, PricedRequest, Relay, SelectionFence};
use std::time::Duration;

#[cfg(test)]
mod card_tests;

#[cfg(feature = "runner-crash-hooks")]
pub(super) fn card_withdrawal_crash_cut() {
    // Cancel and the withdrawal worker can both reach this boundary. Neither
    // can continue while the other is recording the armed crash point.
    static CUT: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _cut = CUT.lock().unwrap_or_else(|p| p.into_inner());
    super::crash_hook::reached("CardWithdrawalAfterTerminal");
}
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
        on_owner_change: impl FnOnce(),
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
        self.store.write_then(
            session,
            |tx| {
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
                        .is_some_and(|owned| owned.same_reservation(hold))
                };
                if self.takes_spend_check_waits() && live && credential.is_some() {
                    if let Some((current, losing)) =
                        current.as_ref().zip(next).filter(|(current, next)| {
                            current
                                .budget_hold
                                .as_ref()
                                .is_some_and(|hold| hold.owner() != next.owner())
                        })
                    {
                        let mut current = current.clone();
                        if !fence.is_some_and(|fence| fence.model_trial) {
                            Self::end_changed_budget_owner_in(tx, &mut current, self.now())?;
                        }
                        tx.owe_unused_budget_release(losing, scope)?;
                        return Ok((None, true));
                    }
                }
                // Title and summary traffic can use another account. Its reservation is not
                // the main run's reservation, and its credential must not supersede a main check.
                if side && live && credential.is_some() {
                    if let Some(incidental) = next.filter(|hold| !owns(hold)) {
                        tx.owe_budget_release(incidental, scope)?;
                    }
                    // Older plugins can omit `step: "main"` even on requests for
                    // the run's model. Freeze the limits only if the models match.
                    if let (Some(mut current), Some(limits)) = (current, limits) {
                        let limits = limits.for_run(&current);
                        if current.freeze_routed_limits(limits) {
                            tx.put_run_state(run, &current)?;
                        }
                    }
                    return Ok((revision, false));
                }
                let Some(credential) = credential.filter(|_| live) else {
                    // The caller refuses the step, so nothing goes out on this hold.
                    if let Some(losing) = next.filter(|hold| !owns(hold)) {
                        if current.is_some() {
                            tx.owe_unused_budget_release(losing, scope)?;
                        } else {
                            tx.owe_budget_release(losing, scope)?;
                        }
                    }
                    return Ok((None, false));
                };
                let mut current = current.expect("the live run was read in this transaction");
                let kept = if next.is_none() && fence.is_some_and(|fence| fence.preserve_hold) {
                    current.budget_hold.clone()
                } else {
                    None
                };
                let hold_changed =
                    install_selection_hold(tx, &mut current, next.or(kept.as_ref()), credential)?;
                let limits = limits.and_then(|limits| limits.for_run(&current));
                let limits_changed = current.freeze_routed_limits(limits);
                if hold_changed || limits_changed {
                    tx.put_run_state(run, &current)?;
                }
                Ok((Some(current.spend_revision()), false))
            },
            |(revision, owner_changed)| {
                // Terminal writes release the run's routing admissions after commit. A continuation
                // must drop its admission-order guard before that release can take the guard again.
                if owner_changed {
                    on_owner_change();
                    self.held_steps.wake();
                }
                revision
            },
        )
    }

    pub fn start_budget_release_worker(&self, relay: Arc<Relay>) {
        self.budget_release_worker.get_or_init(|| {
            let store = self.store.clone();
            let clock = self.clock.clone();
            ReleaseWorker(tokio::spawn(async move {
                let again = |done: Result<Option<Duration>, crate::Error>, what| {
                    done.unwrap_or_else(|error| {
                        tracing::warn!(target: "budget", %error, "could not process a pending {what}");
                        Some(Duration::from_secs(30))
                    })
                };
                loop {
                    let (released, withdrawn) = tokio::join!(
                        release_once(&store, &relay, &clock),
                        withdraw_once(&store, &relay, &clock)
                    );
                    let wait = [
                        again(released, "budget release"),
                        again(withdrawn, "approval withdrawal"),
                    ]
                    .into_iter()
                    .flatten()
                    .min();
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
        .is_some_and(|(next, current)| next.same_reservation(current));
    let mut learned_owner = false;
    if !keep {
        if let Some(replaced) = &run.budget_hold {
            tx.owe_budget_release(replaced, run.scope.as_ref())?;
        }
        run.budget_hold = next.cloned();
    } else if let Some((current, owner)) = run
        .budget_hold
        .as_mut()
        .filter(|hold| hold.owner.is_none())
        .zip(next.and_then(|hold| hold.owner.as_ref()))
    {
        current.owner = Some(owner.clone());
        learned_owner = true;
    }
    let checks = run.spend_checks.get_or_insert_with(Default::default);
    if keep && checks.credential_id.as_deref() == Some(credential) {
        return Ok(learned_owner);
    }
    // The router priced the first request for the sign-in it had chosen then. For another one the
    // hold covers nothing of it.
    if keep && checks.credential_id.is_some() {
        if let Some(priced) = run
            .budget_hold
            .as_mut()
            .and_then(|hold| hold.first_step.as_mut())
        {
            *priced = PricedRequest::NOTHING;
        }
    }
    checks.revision = checks
        .revision
        .checked_add(1)
        .ok_or(rusqlite::Error::InvalidQuery)?;
    checks.credential_id = run.budget_hold.as_ref().map(|_| credential.to_owned());
    Ok(true)
}

/// No session lock or store writer is held across owner discovery, route opening or the reply.
pub(super) async fn release_once(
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
                &work.owner,
                &work.hold_id,
                work.ended_run_id.as_deref(),
                work.nothing_sent,
                remaining,
            )
            .await;
    let store = store.clone();
    let now = clock();
    tokio::task::spawn_blocking(move || store.settle_budget_release(&work, answered, now))
        .await??;
    Ok(Some(Duration::ZERO))
}

/// Take back one approval that a run no longer waits for.
pub(super) async fn withdraw_once(
    store: &Store,
    relay: &Relay,
    clock: &Clock,
) -> Result<Option<Duration>, crate::Error> {
    let reader = store.clone();
    let Some(work) = tokio::task::spawn_blocking(move || reader.next_card_withdrawal()).await??
    else {
        return Ok(None);
    };
    let now = clock();
    if work.due_ms > now {
        let wait = (work.due_ms - now).min(crate::routing::WALL_CLOCK_LOOK_MS);
        return Ok(Some(Duration::from_millis(wait)));
    }
    // The terminal write and its cleanup obligation are durable here, but
    // the budget owner has not received the withdrawal.
    #[cfg(feature = "runner-crash-hooks")]
    card_withdrawal_crash_cut();
    let answered = relay
        .withdraw_card(work.scope.as_ref(), &work.owner, &work.request_id)
        .await;
    let store = store.clone();
    let now = clock();
    tokio::task::spawn_blocking(move || store.settle_card_withdrawal(&work, answered, now))
        .await??;
    Ok(Some(Duration::ZERO))
}

/// When to stop giving back a hold whose owner didn't say how long it keeps it.
pub(crate) fn unknown_hold_end() -> u64 {
    crate::now().0.saturating_add(24 * 60 * 60 * 1000)
}

impl Runner {
    /// An answer that came after its step had stopped waiting. A run that goes on asks again and
    /// gets the same answer. A cancelled run cannot take an approval even while the host
    /// is still stopping; the terminal write only sees approvals saved in a pause.
    pub(crate) fn settle_late_verdict(
        &self,
        late: &crate::routing::LateVerdict,
        answer: &Value,
    ) -> Result<(), crate::Error> {
        let asks = answer["decision"] == "pending";
        let hold = answer["hold_id"]
            .as_str()
            .filter(|_| answer["decision"] == "allow" && !late.extends_hold)
            .map(|hold_id| PlacedHold {
                hold_id: hold_id.to_owned(),
                expires_at_ms: answer["hold_expires_at_ms"]
                    .as_u64()
                    .unwrap_or_else(unknown_hold_end),
                admission_id: late.request_id.clone(),
                owner: Some(late.owner.clone()),
                first_step: None,
            });
        if !asks && hold.is_none() {
            return Ok(());
        }
        self.store.write(&late.session, |tx| {
            let run = tx.run_state::<RunRecord>(&late.run_id)?;
            let ended = run.as_ref().is_none_or(RunRecord::terminal);
            if asks && (ended || run.as_ref().is_some_and(|run| run.cancel_requested)) {
                tx.owe_card_withdrawal(&late.owner, &late.request_id, late.scope.as_ref())?;
            }
            if !ended {
                return Ok(());
            }
            let own = run.as_ref().and_then(|run| run.budget_hold.as_ref());
            if let Some(hold) =
                hold.filter(|hold| own.is_none_or(|own| !own.same_reservation(hold)))
            {
                if run.is_some() {
                    tx.owe_unused_budget_release(&hold, late.scope.as_ref())?;
                } else {
                    tx.owe_budget_release(&hold, late.scope.as_ref())?;
                }
            }
            Ok(())
        })
    }
}
