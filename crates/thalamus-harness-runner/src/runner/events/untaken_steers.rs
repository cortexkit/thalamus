//! The host's untaken steers: when a run's turn is stopped with steers the host still
//! held, the host runs them in a turn of their own, and this gives that turn a run.
use super::*;

impl Runner {
    /// Give the steers the host still held untaken when their run's turn was stopped, and
    /// which it now runs in one turn of their own (`Host::untaken_steers`; Claude Code
    /// starts that turn right after its interrupt, taking in everything it held queued
    /// together), the run that turn belongs to. They leave the stopped run, which ends
    /// with its stop as usual. When an interrupting send was waiting with them, its turn
    /// takes them in, so they join its run as its steers; otherwise the first of them
    /// starts a new pending run, like an ordinary prompt the host was handed, and the
    /// others join that run. Every receipt is the hand-over already made, which lands on
    /// that run once a model request carries it; nothing is sent to the host again. The
    /// stopped run may have ended already, in a pass that read the runs before the stop
    /// was seen; the steers leave it all the same. This runs before any landing is read,
    /// and the host releases a steer before its turn's request can carry it, so the
    /// landing is always read as the new run's.
    pub(crate) fn start_runs_for_untaken_steers(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        host_session: &thalamus_harness::contract::SessionId,
        (runs, sends): (&mut Vec<RunRecord>, &mut Vec<SendRecord>),
        stored_runs: &mut Vec<(String, String)>,
    ) -> Result<(), Error> {
        // The sends handed over and still waiting for their result (an ordered steer waits
        // with a `pending` result until its receipt is final): steers, and a steer an
        // earlier pass already made the start of a run, which goes as a prompt (`queue`).
        let handed: Vec<(usize, DeliveryId)> = sends
            .iter()
            .enumerate()
            .filter(|(_, send)| {
                send.lineage == session.lineage
                    && send.state == SendState::Accepted
                    && matches!(send.delivery.as_str(), "steer" | "queue")
                    && !send.delivery_id.is_empty()
                    && !send.delivered.as_ref().is_some_and(|d| d.is_delivered())
            })
            .map(|(index, send)| (index, DeliveryId(send.delivery_id.clone())))
            .collect();
        if handed.is_empty() {
            return Ok(());
        }
        let ids: Vec<DeliveryId> = handed.iter().map(|(_, id)| id.clone()).collect();
        let groups = self
            .host_for(session)?
            .untaken_steers(&session.key, host_session, &ids);
        let mut changed_runs = BTreeSet::new();
        let mut changed_sends = Vec::new();
        let mut events = Vec::new();
        // Each steer and the run it leaves, which may have ended already.
        let mut left_runs: Vec<(String, String)> = Vec::new();
        for group in groups {
            let members: Vec<usize> = group
                .steers
                .iter()
                .filter_map(|id| {
                    handed
                        .iter()
                        .find(|(_, handed)| handed == id)
                        .map(|(index, _)| *index)
                })
                .collect();
            let Some(&first) = members.first() else {
                continue;
            };
            // The run the group's turn belongs to: the interrupting send's while it hasn't
            // ended; else the run the first steer started, in this pass or an earlier one
            // (only that start makes a steer go as a prompt).
            let joined = group
                .joins
                .as_ref()
                .and_then(|id| sends.iter().find(|send| send.delivery_id == id.0))
                .map(|send| send.run_id.clone())
                .filter(|run_id| {
                    runs.iter()
                        .any(|run| run.run_id == *run_id && !run.terminal())
                });
            let target = match joined {
                Some(target) => target,
                None if sends[first].delivery != "steer" => sends[first].run_id.clone(),
                None => {
                    let send = &mut sends[first];
                    if let Some(run) = runs.iter_mut().find(|run| run.run_id == send.run_id) {
                        run.steers.retain(|steer| *steer != send.send_id);
                        changed_runs.insert(run.run_id.clone());
                    }
                    left_runs.push((send.run_id.clone(), send.send_id.clone()));
                    let left = send.run_id.clone();
                    super::super::send::start_untaken_steer(send, session_ref);
                    runs.push(pending_ordered_run(
                        session,
                        send,
                        self.run_catalog_period(session),
                    ));
                    changed_runs.insert(send.run_id.clone());
                    changed_sends.push(first);
                    tracing::info!(target: "runner", session = session_ref, run = %left, send = %send.send_id,
                        next = %send.run_id, "a steer the host hadn't taken when its run was stopped starts the run of the turn that takes it");
                    events.push(
                        json!({"event": "send_requeued", "send_id": send.send_id, "run_id": left}),
                    );
                    send.run_id.clone()
                }
            };
            for &index in &members {
                let send = &mut sends[index];
                if send.run_id == target {
                    continue;
                }
                let left = send.run_id.clone();
                if let Some(run) = runs.iter_mut().find(|run| run.run_id == left) {
                    run.steers.retain(|steer| *steer != send.send_id);
                    changed_runs.insert(left.clone());
                }
                left_runs.push((left.clone(), send.send_id.clone()));
                send.run_id = target.clone();
                if let Some(run) = runs.iter_mut().find(|run| run.run_id == target) {
                    run.steers.push(send.send_id.clone());
                }
                changed_runs.insert(target.clone());
                changed_sends.push(index);
                tracing::info!(target: "runner", session = session_ref, run = %left, send = %send.send_id,
                    next = %target, "a steer the host hadn't taken when its run was stopped joins the run of the turn that takes it");
                events.push(
                    json!({"event": "send_requeued", "send_id": send.send_id, "run_id": left}),
                );
            }
            if self.host_for(session)?.needs_steer_replay()
                && sends[first]
                    .pi_replay
                    .as_ref()
                    .is_none_or(|replay| replay.run != target)
            {
                let replay = super::super::pi_replay::Replay {
                    run: target,
                    members: members
                        .iter()
                        .map(|&index| sends[index].delivery_id.clone())
                        .collect(),
                    cleared: false,
                    retries: Default::default(),
                };
                for &index in &members {
                    sends[index].pi_replay = Some(replay.clone());
                    changed_sends.push(index);
                }
            }
        }
        if changed_sends.is_empty() {
            return Ok(());
        }
        let written = self.store.write(session_ref, |tx| {
            if tx.live_run_rows()? != *stored_runs {
                return Ok(None);
            }
            for index in &changed_sends {
                tx.put_send(&sends[*index].send_id, &sends[*index])?;
            }
            for (run_id, send_id) in &left_runs {
                tx.leave_run(run_id, send_id)?;
                if !runs.iter().any(|run| run.run_id == *run_id) {
                    if let Some(mut run) = tx.run_state::<RunRecord>(run_id)? {
                        run.steers.retain(|steer| steer != send_id);
                        tx.put_run_state(run_id, &run)?;
                    }
                }
            }
            for run in runs.iter().filter(|run| changed_runs.contains(&run.run_id)) {
                tx.put_run_state(&run.run_id, run)?;
            }
            for event in events {
                tx.event(event);
            }
            Ok(Some(tx.live_run_rows()?))
        })?;
        let Some(written) = written else {
            let promotions = pending_pi_promotions(session, sends);
            log_discarded_pi_promotions(session_ref, "start_untaken_steers", &promotions);
            if sends.iter().any(|send| is_pi_promoted_steer(session, send)) {
                self.schedule_pi_promotion_follow_up(session_ref);
            }
            return Err(runs_changed(session_ref));
        };
        *stored_runs = written;
        Ok(())
    }

    /// Moves each steer that landed after its own run had ended into the run the host took
    /// it in with, on a host that runs such a steer with its next run
    /// ([`host::Host::runs_late_steers_with_its_next_run`]): its message and the reply that
    /// follows it in the host's history are that run's, so that run ends on that reply.
    /// That run is the one whose own message the host was given: such a host runs one run
    /// at a time, and the runs waiting behind it have given the host nothing yet. With no
    /// such run, or more than one, the steer stays where it is. Only a steer whose landing
    /// the runner hasn't recorded yet moves, so it moves once.
    pub(crate) fn join_late_steers(
        &self,
        session_ref: &str,
        session: &SessionRecord,
    ) -> Result<(), Error> {
        if !self.host_for(session)?.runs_late_steers_with_its_next_run() {
            return Ok(());
        }
        let (sends, runs): (Vec<SendRecord>, Vec<RunRecord>) =
            self.store.read(session_ref, |tx| {
                Ok((
                    tx.live_sends_on(&session.lineage)?,
                    tx.live_runs_on(&session.lineage)?,
                ))
            })?;
        let live = |run_id: &str| {
            runs.iter().any(|run| {
                run.run_id == run_id && run.lineage == session.lineage && !run.terminal()
            })
        };
        let mut late = Vec::new();
        for send in sends.iter().filter(|send| {
            send.delivery == "steer"
                && send.lineage == session.lineage
                && send.delivered.as_ref().is_none_or(|delivered| {
                    delivered.r#as == cortexkit_role_llm_runner::send::delivered_as::PENDING
                })
                && !live(&send.run_id)
        }) {
            let Some(receipt) = self
                .receipts
                .record(&DeliveryId(send.delivery_id.clone()))?
            else {
                continue;
            };
            if let (ReceiptState::Landed { .. }, Some(ids)) =
                (&receipt.state, receipt.host_metadata)
            {
                late.push((send.clone(), ids.message_id.0));
            }
        }
        if late.is_empty() {
            return Ok(());
        }
        let taking: Vec<&str> = runs
            .iter()
            .filter(|run| live(&run.run_id))
            .filter(|run| {
                sends.iter().any(|send| {
                    send.send_id == run.send_id && send.run_id == run.run_id && self.handed(send)
                })
            })
            .map(|run| run.run_id.as_str())
            .collect();
        let [joined] = taking.as_slice() else {
            return Ok(());
        };
        for (mut send, mid) in late {
            let left = std::mem::replace(&mut send.run_id, (*joined).to_owned());
            self.store.write(session_ref, |tx| {
                tx.put_send(&send.send_id, &send)?;
                tx.join_run(joined, &send.send_id)?;
                tx.bind_mid_owner(&mid, joined, None)?;
                if let Some(mut run) = tx.run_state::<RunRecord>(&left)? {
                    if run.steers.contains(&send.send_id) {
                        run.steers.retain(|id| *id != send.send_id);
                        tx.put_run_state(&left, &run)?;
                    }
                }
                Ok(())
            })?;
            tracing::info!(target: "runner", session = %session_ref, send_id = %send.send_id, from = %left, to = %joined,
                "a steer whose run had ended went in with the host's next run, and joins it");
        }
        self.store.window_changed(session_ref);
        Ok(())
    }

    /// Whether `send`, an ordered steer its host keeps until the agent can take it
    /// ([`host::Host::keeps_steers_until_stored`]), expired before the agent was given it.
    /// The host compares the expiry with the same clock, and says so under the same ledger
    /// lock, when it claims a steer for its agent.
    pub(crate) fn kept_steer_expired(
        &self,
        session: &SessionRecord,
        send: &SendRecord,
        now: u64,
    ) -> Result<bool, Error> {
        let due = send
            .ordered
            .as_ref()
            .and_then(|order| order.expires_at_ms)
            .is_some_and(|at| now >= at);
        let host = self.host_for(session)?;
        if !due || !host.keeps_steers_until_stored() {
            return Ok(false);
        }
        let _ledger = self.ledger.lock().map_err(|_| "ledger mutex poisoned")?;
        Ok(!host.steer_with_agent(&DeliveryId(send.delivery_id.clone())))
    }

    /// Return `send`, an ordered steer chosen for a run whose model loop stopped before
    /// the steer's row reached the host, to the queue, or expire it when it carries an
    /// expiry. It leaves the run it was chosen for, and `receipt`, the reservation of
    /// native ids made for it, is retired `no_longer_current`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn requeue_unlanded_steer(
        &self,
        session_ref: &str,
        send: &mut SendRecord,
        receipt: Option<&Receipt>,
        runs: &mut [RunRecord],
        changed_runs: &mut BTreeSet<String>,
        events: &mut Vec<Value>,
        now: u64,
    ) -> Result<(), Error> {
        let left = send.run_id.clone();
        let old_delivery = send.delivery_id.clone();
        for run in runs
            .iter_mut()
            .filter(|run| run.steers.contains(&send.send_id))
        {
            run.steers.retain(|id| *id != send.send_id);
            changed_runs.insert(run.run_id.clone());
        }
        if send
            .ordered
            .as_ref()
            .is_some_and(|order| order.expires_at_ms.is_some())
        {
            send.state = SendState::Expired;
            send.prompt = None;
            events.push(json!({"event": "send_expired", "send_id": send.send_id}));
        } else {
            // The prompt left the send record once the reservation held it.
            if send.prompt.is_none() {
                send.prompt = receipt.map(|receipt| receipt.request.text.clone());
            }
            super::super::send::requeue_ordered_steer(send, session_ref);
            events.push(json!({"event": "send_requeued", "send_id": send.send_id, "run_id": left}));
        }
        let in_memory = runs.iter().any(|run| run.run_id == left);
        self.store.write(session_ref, |tx| {
            tx.put_send(&send.send_id, send)?;
            if send.state == SendState::Accepted {
                tx.copy_send_uploads(&old_delivery, &send.delivery_id)?;
            }
            for run in runs.iter().filter(|run| changed_runs.contains(&run.run_id)) {
                tx.put_run_state(&run.run_id, run)?;
            }
            // A run that already ended is no longer among the live runs.
            if !in_memory {
                if let Some(mut run) = tx.run_state::<RunRecord>(&left)? {
                    if run.steers.contains(&send.send_id) {
                        run.steers.retain(|id| *id != send.send_id);
                        tx.put_run_state(&left, &run)?;
                    }
                }
            }
            Ok(())
        })?;
        if receipt.is_some() {
            self.ledger
                .lock()
                .map_err(|_| "ledger mutex poisoned")?
                .transition(
                    &DeliveryId(old_delivery),
                    ReceiptState::NotSent {
                        reason: NotSentReason::NoLongerCurrent,
                    },
                    Timestamp(now),
                )?;
        }
        self.store.window_changed(session_ref);
        Ok(())
    }
}
