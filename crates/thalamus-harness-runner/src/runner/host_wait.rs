//! A due prompt that can be proven not to have reached a host cannot wait forever for one.
use super::{catalog_trust::TrustRefusal, program_refusal::Wanted, *};
use cortexkit_role_llm_runner::errors::CAUSE_SWITCHED_OFF;
use std::collections::BTreeSet;
use thalamus_harness::ledger::ReceiptState;

const WAIT_MS: u64 = 300_000;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HostWait {
    due_at_ms: u64,
    cause: String,
}

impl HostWait {
    pub(super) fn ends_at(&self) -> u64 {
        self.due_at_ms.saturating_add(WAIT_MS)
    }
}

/// A session with a wait past its time. It is kept only in memory: after a restart the host is
/// tried anew anyway.
pub(super) struct Overdue {
    /// When a look first found the wait past its time.
    since: u64,
    /// The host's own note of an earlier failure was met once, and the prompt offered again.
    offered: bool,
}

/// What a look at the session's waits knows of its host.
#[derive(Clone, Copy, PartialEq)]
enum Look {
    /// The host is still to be tried.
    Ahead,
    /// The host's last try failed, before this look. The prompt is offered again after it.
    FailedBefore,
    /// The host was just tried, and isn't there.
    Failed,
}

/// A fresh delivery id does not erase an earlier hand-over. Require retained proof
/// for every earlier retry generation; a gap or an unreadable receipt is not proof.
pub(super) fn earlier_attempts_proven(
    base: &str,
    current: &str,
    receipts: &[thalamus_harness::ledger::Receipt],
) -> bool {
    let Some(mut stem) = current
        .strip_suffix(":start")
        .or_else(|| current.strip_suffix(":join"))
        .map(str::to_owned)
    else {
        return false;
    };
    while stem != base {
        let Some((prefix, attempt)) = stem.rsplit_once(':') else {
            return false;
        };
        let previous = if attempt == "again" {
            prefix.to_owned()
        } else if let Some(number) = attempt
            .strip_prefix("again")
            .and_then(|n| n.parse::<u64>().ok())
        {
            match number {
                0 | 1 => return false,
                2 => format!("{prefix}:again"),
                n => format!("{prefix}:again{}", n - 1),
            }
        } else if let Some(number) = attempt
            .strip_prefix('r')
            .and_then(|n| n.parse::<u64>().ok())
        {
            match number {
                0 => return false,
                1 => prefix.to_owned(),
                n => format!("{prefix}:r{}", n - 1),
            }
        } else {
            return false;
        };
        if !receipts.iter().any(|receipt| {
            receipt.request.delivery_id.0 == format!("{previous}:start")
                || receipt.request.delivery_id.0 == format!("{previous}:join")
        }) {
            return false;
        }
        stem = previous;
    }
    receipts
        .iter()
        .filter(|receipt| receipt.request.delivery_id.0 != current)
        .all(|receipt| {
            receipt.state == ReceiptState::Accepted
                || (matches!(receipt.state, ReceiptState::NotSent { .. })
                    && receipt.not_forwarded.is_some())
        })
}

impl Runner {
    #[cfg(any(test, feature = "test-seams"))]
    #[cfg(any(unix, windows))]
    pub fn hold_host_handover_for_test(&self, reference: &str) {
        assert!(self.begin_intake(reference));
    }

    /// Advance only an already recorded host wait in real-host tests. The clock-rule
    /// tests use the injected runner clock; these tests avoid five minutes of wall time.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn age_host_wait_for_test(&self, reference: &str, send_id: &str, elapsed: u64) {
        self.store
            .write(reference, |tx| {
                let mut send: SendRecord = tx.send(send_id)?.expect("accepted send");
                send.host_wait
                    .as_mut()
                    .expect("a proven host wait")
                    .due_at_ms = self.now().saturating_sub(elapsed);
                tx.put_send(send_id, &send)
            })
            .unwrap();
    }

    /// Record a host-only wait, or retire waits recorded past their deadline once the host was
    /// tried after it ([`Self::overdue_ends`]). A `cause` says that a try just failed; without
    /// one the host is still to be tried.
    /// Callers hold the session lock, including before any relaunch or hand-over. The
    /// ledger lock fences retirement against an adapter claiming the same delivery.
    pub fn host_waiting(&self, reference: &str, cause: Option<&str>) -> Result<(), Error> {
        self.host_waiting_on(reference, cause, None)
    }

    /// [`Self::host_waiting`] for a `cause` that the host remembers from an earlier try.
    pub(super) fn host_failed_before(&self, reference: &str, cause: &str) -> Result<(), Error> {
        self.look_at_waits(reference, Some(cause), None, Look::FailedBefore)
    }

    /// Whether a wait past its time ends at this look. A sleeping computer can let the whole
    /// time pass without one try of the host, so the host is tried once more first. The wait
    /// ends when that try fails, or when as much time again has passed without a try.
    fn overdue_ends(&self, reference: &str, look: Look, now: u64) -> bool {
        let mut overdue = self.overdue_waits.lock().unwrap_or_else(|p| p.into_inner());
        let Some(wait) = overdue.get_mut(reference) else {
            overdue.insert(
                reference.to_owned(),
                Overdue {
                    since: now,
                    offered: look == Look::FailedBefore,
                },
            );
            return false;
        };
        let failed = match look {
            Look::Ahead => false,
            Look::FailedBefore => std::mem::replace(&mut wait.offered, true),
            Look::Failed => true,
        };
        failed || now.saturating_sub(wait.since) >= WAIT_MS
    }

    /// End the session's sends whose turn is due now, because the model catalog lets no
    /// turn start. The same proof as for a host that never came is needed that the words
    /// reached none. Whether one ended.
    pub(super) fn end_due_sends(
        &self,
        reference: &str,
        lineage: &str,
        refusal: TrustRefusal,
    ) -> Result<bool, Error> {
        if self.intake_running(reference) {
            return Ok(false);
        }
        self.retire_due(reference, None, Some(lineage), Some(refusal), false)
    }

    /// End every message that waits in a chat whose harness is switched off, whatever it waits
    /// for, with the same proof that its words reached no model. Whether one ended.
    pub(super) fn end_undeliverable(&self, reference: &str) -> Result<bool, Error> {
        self.retire_due(reference, Some(CAUSE_SWITCHED_OFF), None, None, true)
    }

    /// A caller that has already read the current lineage under the session lock
    /// can use it directly instead of extracting it again from the session record.
    pub(super) fn host_waiting_on(
        &self,
        reference: &str,
        cause: Option<&str>,
        lineage: Option<&str>,
    ) -> Result<(), Error> {
        let look = match cause {
            Some(_) => Look::Failed,
            None => Look::Ahead,
        };
        self.look_at_waits(reference, cause, lineage, look)
    }

    fn look_at_waits(
        &self,
        reference: &str,
        cause: Option<&str>,
        lineage: Option<&str>,
        look: Look,
    ) -> Result<(), Error> {
        let held = self.held(reference);
        if self.intake_running(reference) && !held {
            return Ok(());
        }
        // The model catalog's trust state can hold a session's starts too. Their waiting
        // sends end for that reason if they do, not because the host was away.
        let draining = (self.has_host_drains() || self.catalog_holds_starts())
            && self
                .store
                .snapshot(reference, |tx| tx.session::<SessionRecord>())?
                .is_some_and(|session| self.host_drain_phase(&session).is_some());
        let cause = if draining || held { None } else { cause };
        let now = self.now();
        let (begins, overdue) = self.store.snapshot(reference, |tx| {
            let sends: Vec<SendRecord> = match lineage {
                Some(lineage) => tx.live_sends_on(lineage)?,
                None => tx.live_sends()?,
            };
            let (mut begins, mut overdue) = (false, false);
            for send in sends.iter().filter(|send| {
                send.state == SendState::Accepted
                    && send.delivered.is_none()
                    && send.not_delivered.is_none()
                    && !send
                        .send_awaits
                        .as_deref()
                        .is_some_and(super::plan_wait::is_account_wait)
            }) {
                match &send.host_wait {
                    Some(wait) => {
                        overdue |= draining || now >= wait.ends_at();
                    }
                    None => begins |= cause.is_some(),
                }
            }
            Ok((begins, overdue))
        })?;
        if !overdue {
            self.overdue_waits
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(reference);
        }
        if !begins && !overdue {
            return Ok(());
        }
        if draining {
            // A previously unreachable host can be adopted for a planned update.
            // Do not carry a host-unavailable deadline into the drain.
            return self.store.write(reference, |tx| {
                let sends: Vec<SendRecord> = tx.live_sends()?;
                for mut send in sends {
                    if send.host_wait.take().is_some() {
                        tx.put_send(&send.send_id, &send)?;
                    }
                }
                Ok(())
            });
        }
        // The last host retry cannot run during a hold, but the send's recorded deadline
        // still retires it. The write below requires the same evidence of non-delivery.
        let ends = overdue && (held || self.overdue_ends(reference, look, now));
        if !begins && !ends {
            return Ok(());
        }
        self.retire_due(reference, cause, lineage, None, ends)
            .map(drop)
    }

    /// Note since when the session's due sends wait for a host that is away for `cause`,
    /// and end those that waited too long if `overdue_ends`, or every due one when `refused`. A
    /// harness that is switched off as the `cause` ends all of them.
    /// Answers whether one ended.
    fn retire_due(
        &self,
        reference: &str,
        cause: Option<&str>,
        lineage: Option<&str>,
        refused: Option<TrustRefusal>,
        overdue_ends: bool,
    ) -> Result<bool, Error> {
        let now = self.now();
        // The session guard keeps the timing facts current until the write below.
        // Only a new wait or a deadline that can fire needs to read past live runs.
        let boundary = self.store.snapshot(reference, |tx| match lineage {
            Some(lineage) => tx.host_wait_boundary(lineage).map(Some),
            None => tx
                .session::<SessionRecord>()?
                .map(|s| tx.host_wait_boundary(&s.lineage))
                .transpose(),
        })?;
        let Some((due_after, ceiling_wait, paused)) = boundary else {
            return Ok(false);
        };
        let off = cause == Some(CAUSE_SWITCHED_OFF);
        // An unreachable host does not prove that a context ceiling cleared.
        if ceiling_wait && !off {
            return Ok(false);
        }
        let mut any_ended = false;
        let ledger = self.ledger.lock().map_err(|_| "ledger mutex poisoned")?;
        let notices = self.store.write(reference, |tx| {
            let Some(session) = tx.session::<SessionRecord>()? else {
                return Ok(Vec::new());
            };
            if session.expired_at.is_some()
                || session.ended_reason.is_some()
                || (session.relaunch_failure.is_some() && !off)
            {
                return Ok(Vec::new());
            }
            let (_, transport) = tx.transport()?;
            if !transport["refusal"].is_null() {
                return Ok(Vec::new());
            }
            let mut sends: Vec<SendRecord> = tx.live_sends_on(&session.lineage)?;
            let mut runs: Vec<RunRecord> = tx.live_runs_on(&session.lineage)?;
            let selected_on = self.selected_turn_on(&session.harness);
            let selected_order = selected_on && sends.iter().any(super::selected_turn::tagged);
            let selected_head = if selected_order {
                self.starter_head_in(tx, &session, &sends)?
                    .map(|send| send.send_id.clone())
            } else {
                None
            };
            let busy = paused || runs.iter().any(|run| run.state == "active");
            let held = session.hold.as_ref().is_some_and(|hold| hold.on);
            let first_start = sends
                .iter()
                .find(|send| {
                    send.lineage == session.lineage
                        && (selected_on || !super::selected_turn::tagged(send))
                        && send.state == SendState::Accepted
                        && send.delivered.is_none()
                        && !send.delivery.is_empty()
                        && runs.iter().any(|run| {
                            run.run_id == send.run_id
                                && run.send_id == send.send_id
                                && run.state == "pending"
                        })
                })
                .map(|send| send.send_id.clone());
            let describe = self.delivery_describe(&session.harness);
            let drain_held_until = self.drain_held_until(reference, &session);
            let launch_block = std::cell::OnceCell::new();
            let mut notices = Vec::new();
            for send in &mut sends {
                let selected = super::selected_turn::tagged(send);
                if send.lineage != session.lineage
                    || send.state != SendState::Accepted
                    || send.delivered.is_some()
                    || send.not_delivered.is_some()
                    || (selected && !selected_on)
                {
                    continue;
                }
                // A missing host doesn't start a deadline for a message held back for its
                // account. A permanent catalog refusal still applies to that message, and so
                // does the switch.
                if refused.is_none()
                    && !off
                    && send
                        .send_awaits
                        .as_deref()
                        .is_some_and(super::plan_wait::is_account_wait)
                {
                    continue;
                }
                let receipt = tx.delivery_receipt(&send.delivery_id)?;
                let unhanded = match &receipt {
                    Some(receipt) => receipt.state == ReceiptState::Accepted,
                    None => send.prompt.is_some(),
                };
                if !unhanded {
                    continue;
                }
                let base = format!(
                    "{DELIVERY_PREFIX}{reference}:{}:{}",
                    session.lineage_no,
                    super::send::short(&send.send_id)
                );
                let attempts = tx.deliveries_under(&base)?;
                if !earlier_attempts_proven(&base, &send.delivery_id, &attempts) {
                    continue;
                }
                let run = runs.iter().find(|run| run.run_id == send.run_id);
                let joining = send.delivery == "steer"
                    && run.is_some_and(|run| run.state == "active" && run.send_id != send.send_id);
                let own_pending =
                    run.is_some_and(|run| run.send_id == send.send_id && run.state == "pending");
                let ordered_due = super::selected_turn::waits_for_boundary(send)
                    && send.ordered.as_ref().is_some_and(|order| {
                        !order.withdraw_requested
                            && !order.staged
                            && !order.expires_at_ms.is_some_and(|at| now >= at)
                            && super::delivery::choose(order, false, false, false, &describe)
                                == Some(cortexkit_role_llm_runner::delivery_order::Mode::IdleStart)
                    });
                let first = selected_head
                    .as_ref()
                    .or(first_start.as_ref())
                    .is_none_or(|id| id == &send.send_id);
                let held_due = held
                    && refused.is_none()
                    && overdue_ends
                    && send
                        .host_wait
                        .as_ref()
                        .is_some_and(|wait| now >= wait.ends_at());
                if held_due
                    && send
                        .ordered
                        .as_ref()
                        .and_then(|order| order.expires_at_ms)
                        .is_some_and(|at| now >= at)
                {
                    continue;
                }
                if !off
                    && !held_due
                    && !joining
                    && (busy || !first || (!own_pending && !ordered_due))
                {
                    continue;
                }
                // The turn a send joins is stopped by its own next model request.
                if joining && refused.is_some() {
                    continue;
                }
                let cause = if refused.is_some() {
                    None
                } else {
                    if send.host_wait.is_none() {
                        let Some(cause) = cause else { continue };
                        send.host_wait = Some(HostWait {
                            due_at_ms: send
                                .accepted_at
                                .max(if joining { 0 } else { due_after })
                                .max(drain_held_until),
                            cause: cause.into(),
                        });
                        tx.put_send(&send.send_id, send)?;
                    }
                    let wait = send.host_wait.as_ref().expect("the host wait was recorded");
                    if !off && (!overdue_ends || now < wait.ends_at()) {
                        continue;
                    }
                    // The harness can have been switched off after the wait began.
                    Some(if off {
                        CAUSE_SWITCHED_OFF.to_owned()
                    } else {
                        wait.cause.clone()
                    })
                };
                for earlier in attempts
                    .iter()
                    .filter(|receipt| receipt.request.delivery_id.0 != send.delivery_id)
                {
                    if let store::Retired::Now(notice) =
                        tx.retire_unhanded(&ledger, &earlier.request.delivery_id.0, now)?
                    {
                        notices.push(notice);
                    }
                }
                let retired = if receipt.is_none() {
                    let Some(request) = send
                        .prompt
                        .as_deref()
                        .and_then(|prompt| self.delivery_request(&session, send, prompt))
                    else {
                        continue;
                    };
                    tx.retire_unadmitted(&ledger, request, now)?
                } else {
                    tx.retire_unhanded(&ledger, &send.delivery_id, now)?
                };
                match retired {
                    store::Retired::Handed => continue,
                    store::Retired::Now(notice) => notices.push(notice),
                    store::Retired::Nothing => {}
                }
                let ordered = super::selected_turn::waits_for_boundary(send);
                if !own_pending && (refused.is_some() || off && ordered) {
                    // An ordered send gets its run when it starts one. This was the start,
                    // so the run is there to say why it didn't happen. A message that was to
                    // join another turn has none of its own.
                    if !selected {
                        send.delivery = "queue".into();
                    }
                    runs.push(super::events::pending_ordered_run(&session, send, None));
                }
                let mut events = Vec::new();
                let mut changed = BTreeSet::new();
                super::events::not_delivered(
                    send,
                    &mut runs,
                    if refused.is_some() {
                        cortexkit_role_llm_runner::send::REASON_CATALOG_WITHDRAWN
                    } else {
                        cortexkit_role_llm_runner::send::REASON_HOST_UNAVAILABLE
                    },
                    cause.as_deref(),
                    now,
                    &mut events,
                    &mut changed,
                );
                any_ended = true;
                if let Some(refusal) = refused {
                    for run in runs.iter_mut().filter(|run| changed.contains(&run.run_id)) {
                        run.error = Some(json!(refusal.unstarted_run_error()));
                    }
                } else if let Some((message, detail)) = launch_block.get_or_init(|| {
                    let Ok(host) = self.host_for(&session) else {
                        let off = self.switched_off(&session.harness, Wanted::Send)?;
                        return Some((off.message, off.detail.unwrap_or_default()));
                    };
                    host.launch_block()
                }) {
                    // The run still ends as host_unavailable; name the launch refusal
                    // rather than the generic unavailability of the stopped server.
                    for run in runs.iter_mut().filter(|run| changed.contains(&run.run_id)) {
                        if let Some(error) = &mut run.error {
                            error["message"] = json!(message);
                            error["detail"] = detail.clone();
                            if off && super::causes::enabled() {
                                // The receipts proved no delivery before we retired them.
                                // The new terminal receipts no longer carry that proof.
                                if let Some(cause) =
                                    super::causes::run_cause(error, None, Some(&session.harness))
                                {
                                    super::causes::finish_run_error(
                                        error,
                                        cause,
                                        cortexkit_causes::Started::NO.into(),
                                    );
                                }
                            }
                        }
                    }
                }
                tx.put_send(&send.send_id, send)?;
                for run in runs.iter().filter(|run| changed.contains(&run.run_id)) {
                    tx.put_run_state(&run.run_id, run)?;
                }
                for event in events {
                    tx.event(event);
                }
            }
            Ok(notices)
        })?;
        drop(ledger);
        for notice in notices {
            notice.publish();
        }
        Ok(any_ended)
    }
}
