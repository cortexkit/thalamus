//! Retract a waiting send or cancel a run.

use super::*;

impl Runner {
    pub async fn retract(&self, binding: &Binding, params: &Value) -> Result<Value, Refusal> {
        let session_ref = binding.session_ref()?;
        let _guard = self.lock(&session_ref).await;
        let Some(session) = self.session(&session_ref)? else {
            decode_strict::<RetractRequest>(params, &["submission_id"])?;
            return Ok(json!("not_pending"));
        };
        let send = self
            .store
            .read(&session_ref, |tx| retract_submission(tx, params))?;
        // Check the route before validating extra request fields, so a forged sender
        // field cannot change an unauthorized caller's refusal.
        if !(session.owner.admits(binding)
            || (declares_group(&session.harness, groups::RETRACT_OWN_SEND)
                && send
                    .as_ref()
                    .is_some_and(|send| is_retract_sender(binding, &session.lineage, send))))
        {
            return Err(Refusal::not_owner(Some(&session.owner)));
        }
        decode_strict::<RetractRequest>(params, &["submission_id"])?;
        if let Some(at) = session
            .expired_at
            .or_else(|| self.expiry(&session_ref, &session))
        {
            return Err(Refusal::expired(at));
        }
        let Some(mut send) =
            send.filter(|s| s.state == SendState::Accepted && s.lineage == session.lineage)
        else {
            return Ok(json!("not_pending"));
        };
        // Stopping the old run is the interrupting send's first act. It is already
        // underway, even though the new run is pending.
        if send.interrupt_started || send.interrupt_target.is_some() {
            return Ok(json!("already_started"));
        }
        let run: Option<RunRecord> = self.store.read(&session_ref, |tx| tx.run(&send.run_id))?;
        let starts_run = run.as_ref().is_some_and(|r| r.send_id == send.send_id);
        if starts_run && run.as_ref().is_some_and(|r| r.state != "pending") {
            return Ok(json!("already_started"));
        }
        if send.delivered.as_ref().is_some_and(|d| d.is_delivered()) {
            return Ok(json!("already_started"));
        }
        if send.delivered.as_ref().is_some_and(|d| d.r#as != "pending") {
            return Ok(json!("not_pending"));
        }
        // Its text is in an answer the agent may already have.
        if super::super::answer_notes::is_in_answer(&send) {
            return Ok(json!("already_started"));
        }
        let ledger = self
            .ledger
            .lock()
            .map_err(|_| Refusal::transient("ledger unavailable"))?;
        if self
            .host_for(&session)
            .is_ok_and(|host| host.steer_with_agent(&DeliveryId(send.delivery_id.clone())))
        {
            return Ok(json!("already_started"));
        }
        let now = self.now();
        let withdrawn = self.store.write(&session_ref, |tx| {
            // An adapter may already be preparing the handoff. Retire the delivery
            // in the same commit as the retraction so it cannot be admitted later.
            let retired = match tx.delivery_receipt(&send.delivery_id)? {
                // A message that its host provably never took waits to be offered again.
                Some(receipt)
                    if receipt.state != ReceiptState::Accepted
                        && !(starts_run
                            && matches!(receipt.state, ReceiptState::NotSent { .. })
                            && receipt.not_forwarded.is_some()) =>
                {
                    return Ok(None);
                }
                Some(_) => tx.retire_unhanded(&ledger, &send.delivery_id, now)?,
                None if !send.delivery.is_empty() => match send
                    .prompt
                    .as_deref()
                    .and_then(|prompt| self.delivery_request(&session, &send, prompt))
                {
                    Some(request) => tx.retire_unadmitted(&ledger, request, now)?,
                    None => store::Retired::Nothing,
                },
                // A send still waiting for a delivery-list boundary has not been offered.
                None => store::Retired::Nothing,
            };
            if matches!(retired, store::Retired::Handed) {
                return Ok(None);
            }
            send.state = SendState::Retracted;
            send.prompt = None;
            tx.put_send(&send.send_id, &send)?;
            if let Some(mut run) = run {
                if starts_run {
                    run.state = "retracted".into();
                } else {
                    run.steers.retain(|s| s != &send.send_id);
                }
                tx.put_run(&run.run_id.clone(), &run)?;
            }
            tx.event(json!({"event": "retracted", "submission_id": send.send_id}));
            Ok(Some(retired))
        })?;
        let Some(retired) = withdrawn else {
            return Ok(json!("already_started"));
        };
        if let store::Retired::Now(notice) = retired {
            notice.publish();
        }
        Ok(json!("retracted"))
    }

    /// `run.cancel`, logging each call's caller, the run it named and the answer, so a
    /// Stop that named a run other than the one running can be told from one that never
    /// arrived. A call refused before this handler runs (a caller that may not act on the
    /// session) is not logged here; its caller sees the refusal by code.
    pub(in crate::runner) async fn cancel(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let answer = self.cancel_named_run(binding, params).await;
        let outcome = match &answer {
            Ok(value) => value.as_str().unwrap_or("answered").to_owned(),
            Err(refusal) => format!("refused {}", refusal.code),
        };
        tracing::info!(
            target: "runner",
            session = binding.session_ref().ok().as_deref().unwrap_or("-"),
            caller = ?binding.attested(),
            run_id = params
                .get("run_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("-"),
            outcome = %outcome,
            "run.cancel"
        );
        answer
    }

    async fn cancel_named_run(&self, binding: &Binding, params: &Value) -> Result<Value, Refusal> {
        // Lenient on fields: `at` is not advertised, so it is ignored and the run is
        // cancelled now, as the contract describes for such runners.
        let request: RunCancelRequest =
            serde_json::from_value(params.clone()).map_err(|_| Refusal::invalid("run_id"))?;
        let session_ref = binding.session_ref()?;
        let mut _guard = Some(self.lock(&session_ref).await);
        let Some(session) = self.session(&session_ref)? else {
            return Ok(json!("not_active"));
        };
        if !session.owner.admits(binding) {
            // Besides the owner, only a sender the current plan names with `interrupt` may
            // cancel, and only now: no other cancellation point is admitted from it.
            let interrupter = matches!(binding.attested(), Some(Principal::Reserved { module_id })
                if delivery::sender_grant(&session.senders, module_id).is_some_and(|sender| sender.interrupt));
            if !interrupter || request.at() != cortexkit_role_llm_runner::run::cancel_at::NOW {
                return Err(Refusal::not_owner(Some(&session.owner)));
            }
        }
        if let Some(at) = session
            .expired_at
            .or_else(|| self.expiry(&session_ref, &session))
        {
            return Err(Refusal::expired(at));
        }
        let run: Option<RunRecord> = self
            .store
            .read(&session_ref, |tx| tx.run(&request.run_id))?;
        let run = run.filter(|r| r.lineage == session.lineage);
        let run = match run {
            Some(run) if self.cancellable(&session_ref, &run)? => Some(run),
            _ => None,
        };
        let Some(mut run) = run else {
            return Ok(json!("not_active"));
        };
        run.stopped_by_person |= request.is_person_stop();
        if run.is_spend_paused() {
            self.store
                .write(&session_ref, |tx| self.cancel_spend_pause_in(tx, &mut run))?;
            #[cfg(feature = "runner-crash-hooks")]
            super::super::spend_holds::card_withdrawal_crash_cut();
            self.wake.notify_one();
            return Ok(json!("ack"));
        }
        if self.cancel_restart_wait(&session_ref, &mut run)? {
            if let Some(trigger) = run.restart.as_ref().and_then(|r| r.trigger()) {
                drop(_guard.take());
                self.stop_trigger(&session_ref, &session, trigger).await;
            }
            return Ok(json!("ack"));
        }
        if self.stop_unknown_run(&session_ref, &session, &mut run)? {
            return Ok(json!("ack"));
        }
        let paused = self.store.write(&session_ref, |tx| {
            let Some(mut current) = tx.run::<RunRecord>(&run.run_id)? else {
                return Ok(false);
            };
            current.stopped_by_person |= run.stopped_by_person;
            if self.cancel_spend_pause_in(tx, &mut current)? {
                return Ok(true);
            }
            current.cancel_requested = true;
            tx.put_run(&run.run_id, &current)?;
            Ok(false)
        })?;
        self.stop_card_questions(&session_ref, &run.run_id);
        if paused {
            #[cfg(feature = "runner-crash-hooks")]
            super::super::spend_holds::card_withdrawal_crash_cut();
            self.wake.notify_one();
            return Ok(json!("ack"));
        }
        if let Some(host) = &session.host {
            let _move_activity =
                self.move_activity(&session_ref, crate::agent_data::freeze::Work::Write)?;
            let target = self.host_for(&session)?;
            let interrupt = target.interrupt(&session.key, &host.id);
            // The host is stopped with the session's lock released. Stopping a turn can
            // wait on the host's own next step: Pi answers its abort only once it is idle,
            // and a step it starts first hands Pi's new entries to the runner, which needs
            // this lock. Held here, the two would wait on each other until the step's own
            // deadline (30 s) refused it. The cancel is recorded above, and the run's end is
            // read from the host below, under the lock again.
            drop(_guard.take());
            let _ = interrupt.await;
            _guard = Some(self.lock(&session_ref).await);
        }
        self.observe_locked(&session_ref, &mut _guard).await;
        Ok(json!("ack"))
    }

    /// Whether `run.cancel` stops `run`: it is active, it waits (for a spend limit or a
    /// restart), or its prompt is already in its host's hands.
    fn cancellable(&self, session_ref: &str, run: &RunRecord) -> Result<bool, Error> {
        Ok(under_way(run)
            || (run.state == "pending" && self.pending_run_handed_over(session_ref, run)?))
    }

    /// The session's current run for a stop that names none, chosen by what `run.cancel`
    /// would stop. A run that is under way or waits comes before one whose prompt the host
    /// holds but hasn't started. Of several held prompts the host takes the oldest first.
    /// A send the host hasn't been given is no current run.
    pub(in crate::runner) fn current_run_to_cancel(
        &self,
        session_ref: &str,
    ) -> Result<Option<String>, Error> {
        let runs = self
            .store
            .read(session_ref, |tx| tx.live_runs::<RunRecord>())?;
        if let Some(run) = runs.iter().rev().find(|run| under_way(run)) {
            return Ok(Some(run.run_id.clone()));
        }
        for run in runs {
            if self.cancellable(session_ref, &run)? {
                return Ok(Some(run.run_id));
            }
        }
        Ok(None)
    }

    /// Whether `run`, still `pending`, has its prompt in its host's hands: its send was
    /// handed to the host (`HandedToHost`), handed with its outcome not yet known and
    /// not yet settled, or landed. A host lands a prompt when it stores it, and the run
    /// becomes `active` only at the pass that follows. `run.status` reads such a run as
    /// `active`, and `run.cancel` stops it as it does a started run. A send still queued, not handed to the host, is
    /// withdrawn with `session.retract` instead.
    pub(in crate::runner) fn pending_run_handed_over(
        &self,
        session_ref: &str,
        run: &RunRecord,
    ) -> Result<bool, Error> {
        let send: Option<SendRecord> = self.store.read(session_ref, |tx| tx.send(&run.send_id))?;
        let Some(send) = send.filter(|send| !send.delivery_id.is_empty()) else {
            return Ok(false);
        };
        let Some(receipt) = self
            .receipts
            .record(&DeliveryId(send.delivery_id.clone()))?
        else {
            return Ok(false);
        };
        Ok(match receipt.state {
            ReceiptState::HandedToHost | ReceiptState::Landed { .. } => true,
            ReceiptState::OutcomeUnknown => send.delivered.is_none(),
            _ => false,
        })
    }
}

impl Runner {
    /// Whether a person stopped the run that the session's host was last given. The tools that
    /// its host now cancels hear of that.
    ///
    /// `call_key` names one call. A host can send its cancel late, when another run has begun,
    /// so the run that made the call counts as soon as the call's message is known.
    pub(crate) fn is_stopped_by_person(
        &self,
        session_ref: &str,
        call_key: Option<&str>,
    ) -> Result<bool, Error> {
        #[derive(serde::Deserialize)]
        struct Stopped {
            state: String,
            #[serde(default)]
            cancel_requested: bool,
            #[serde(default)]
            stopped_by_person: bool,
        }
        self.store.snapshot(session_ref, |tx| {
            let Some((Some(lineage), _)) = tx
                .session_projection::<(Option<String>, serde::de::IgnoredAny)>(&[
                    "$.lineage",
                    "$.harness",
                ])?
            else {
                return Ok(false);
            };
            let message = call_key
                .and_then(|key| key.rsplit_once('/'))
                .map(|(mid, _)| mid);
            if let Some(run) = message
                .map(|mid| tx.run_of_call_message(mid))
                .transpose()?
                .flatten()
            {
                if let Some(run) = tx.run_summary::<Stopped>(&run)? {
                    return Ok(run.stopped_by_person);
                }
            }
            let mut before = None;
            while let Some((seq, run)) = tx.newest_run_summary::<Stopped>(&lineage, before)? {
                // A run that only waits for its turn has no calls.
                if run.state != "pending" || run.cancel_requested {
                    return Ok(run.stopped_by_person);
                }
                before = Some(seq);
            }
            Ok(false)
        })
    }
}

#[cfg(test)]
#[path = "cancel_tests.rs"]
mod tests;

/// Whether `run` started and hasn't ended, a run that waits included.
fn under_way(run: &RunRecord) -> bool {
    run.state == "active" || run.is_spend_paused() || run.is_waiting_for_restart()
}
