//! The fork operations themselves, and what the plugin's calls for a fork's child session
//! are answered with.
use super::*;

fn fork_decision_refused() -> Refusal {
    Refusal::new(
        "routing_decision_refused",
        "routing did not grant an account under the head's decision",
        Some(json!({"reason":"unknown_decision"})),
    )
}

use crate::runner::program_refusal::Wanted;

impl Runner {
    /// `session.fork_prepare {}`: name the fork's base, create the fork's child session
    /// and answer its id. The base is the head's newest model request, named here by the
    /// newest message the head stores now. The host takes the base at preparation or at
    /// the first question, according to how it keeps requests (`runner::fork`).
    pub(super) async fn fork_prepare(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let _: fork_answer::ForkPrepareRequest = strict(params, &[])?;
        let not_admitted = || Refusal::not_owner(None);
        let principal = principal(binding).ok_or_else(not_admitted)?;
        let session_ref = binding.session_ref()?;
        // Admission reads the newest accepted plan's `fork_callers`; the session's owner is
        // admitted only when listed.
        let refused = |caller: &str| {
            tracing::info!(target: "runner", session = %session_ref, %caller,
                "fork prepare refused: the caller isn't among the plan's fork callers");
            Err(not_admitted())
        };
        let callers = self
            .store
            .read(&session_ref, |tx| tx.fork_callers())?
            .unwrap_or_default();
        if !listed(&callers, &principal) {
            return refused(&principal);
        }
        let host = self.fork_host(binding.harness()).ok_or_else(|| {
            self.switched_off(binding.harness(), Wanted::Other)
                .unwrap_or_else(unsupported)
        })?;
        let forks = host.forks();
        self.recover_restored(&session_ref).await?;
        let session = self
            .session(&session_ref)?
            .ok_or_else(|| base_unavailable("the session has sent no model request"))?;
        host.serves(&session)?;
        self.check_fork_program(&session).await?;
        let head = session
            .host
            .as_ref()
            .map(|handle| handle.id.0.clone())
            .ok_or_else(|| base_unavailable("the session has sent no model request"))?;
        // A head that stores no message has sent no request a fork could be based on.
        let strict = crate::runner::routing::gateway_owns_accounts(binding.harness());
        let (at, base_run) = self.store.snapshot(&session_ref, |tx| {
            let at = tx.newest_host_mid(&session.lineage)?;
            let base_run = if let Some(at) = at.as_deref().filter(|_| strict) {
                match tx
                    .entry_index_by_mid(&session.lineage, at)?
                    .and_then(|entry| entry.run_id)
                {
                    Some(run) => tx.run_state::<RunRecord>(&run)?,
                    None => None,
                }
            } else {
                None
            };
            Ok((at, base_run))
        })?;
        let at = at.ok_or_else(|| base_unavailable("the session has sent no model request"))?;
        // A send may be admitted after the request used as the fork's base. Its
        // decision cannot replace the decision of the request we are forking.
        let route_decision_id = match base_run {
            Some(run) => run.route_decision_id,
            None if strict => self
                .gateway_request_run(&session_ref)?
                .and_then(|run| run.route_decision_id),
            None => None,
        };
        // The base is the newest request the head has sent by this moment. It is taken
        // before anything below waits, so a request the head sends meanwhile is not it.
        let based_at_ms = crate::now().0;
        // A stored message isn't proof that a request went out: the host says whether one
        // it served is there by `at`, before any fork id is given.
        host.served_base(self, &session, &at).await?;
        // The model the head is on now is the one its newest request went to, or the one
        // its next request goes to.
        let Some(model) = host.session_model(&session, &head).await else {
            return Err(Refusal::transient("the head's model couldn't be read"));
        };
        // A host names the model as its auth plugin registered it; routing knows it by
        // the fleet provider.
        let routing_provider = crate::runner::provider_names::fleet_provider;
        let provider = routing_provider(model["providerID"].as_str().unwrap_or_default());
        let model_id = model["id"].as_str().unwrap_or_default();
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        // The head's account is the one routing admitted last for the head. Admitted for
        // another route than the head's model, it isn't the account the base was sent on.
        let account = match relay
            .filter(|_| route_decision_id.is_none())
            .and_then(|relay| relay.latest_admission(&session_ref))
        {
            // The host names a company gateway's model by the provider it serves. Routing is
            // asked with the gateway's own name, as for the head.
            Some((choice, admitted_provider, admitted_model))
                if self.served_provider(routing_provider(&admitted_provider)) == provider
                    && admitted_model == model_id =>
            {
                Some(FrozenAccount {
                    account_id: choice.account_id,
                    credential_id: choice.credential_id,
                    provider: routing_provider(&admitted_provider).to_owned(),
                    model: model_id.to_owned(),
                    head_key: session_ref.clone(),
                })
            }
            Some(_) => {
                return Err(base_unavailable(
                    "the head's account for its model's route isn't known",
                ))
            }
            None => None,
        };
        // The child session is declared to Astrocyte under the head's owner.
        let owner_principal =
            crate::runner::billing::owner_principal(&session).map_err(|_| unsupported())?;
        let id = uuid::Uuid::new_v4().simple().to_string();
        let fork_id = format!("fork_{id}");
        let child = host.fork_session(&id);
        let now = forks.now_ms();
        let record = ForkRecord {
            fork_id: fork_id.clone(),
            session_ref: session_ref.clone(),
            principal,
            head,
            child: child.clone(),
            at,
            based_at_ms,
            model,
            base: FormerBase::default(),
            account,
            route_decision_id,
            catalog: self.host_for_harness(binding.harness())?.catalog_now(),
            prepared_at_ms: now,
            active_at_ms: now,
            ended_at_ms: None,
            revoked: false,
            branch: Vec::new(),
            owner_principal,
            finished_at_ms: None,
            child_deleted: false,
        };
        // A gateway's base can still be published while prepare is waiting for its file
        // writer. Publish the claim before making the row visible to retirement.
        let publishing = if matches!(
            binding.harness(),
            crate::runner::host::CLAUDE_CODE | crate::runner::host::ANTIGRAVITY
        ) {
            let runner = self
                .self_ref
                .upgrade()
                .ok_or_else(|| Refusal::transient("the runner is stopping"))?;
            let activity =
                self.move_activity(&session_ref, crate::agent_data::freeze::Work::Write)?;
            let claim = forks.claim(&fork_id).expect("new fork id");
            Some((runner, activity, claim))
        } else {
            None
        };
        // The fork's session is declared for billing through its record, so the record
        // is written first. A failed prepare with no saved base can drop it immediately.
        let forget = || {
            let _ = self
                .store
                .write(&session_ref, |tx| tx.remove_fork(&fork_id));
            let _ = self.publish_billing(None);
        };
        // The caller is checked again in the transaction that stores the fork. The host's
        // model was read since the first check, and a refresh that dropped the caller
        // meanwhile revoked only the forks stored by then: its sweep and this insert are
        // ordered by the store, so either the sweep finds this fork or this check finds
        // the new list.
        let stored = self.store.write(&session_ref, |tx| {
            if !listed(&tx.fork_callers()?.unwrap_or_default(), &record.principal) {
                return Ok(false);
            }
            tx.put_fork(&fork_id, &child, &record)?;
            Ok(true)
        })?;
        if !stored {
            return refused(&record.principal);
        }
        if let Some(payer) = self.payer() {
            payer.observe_fork(&record);
        }
        if let Some((runner, activity, claim)) = publishing {
            // A dropped request cannot abandon the claim while the blocking file
            // writer can still publish. This task keeps the row available for cleanup
            // if preparation fails or the caller was revoked.
            tokio::spawn(async move {
                let (_activity, _claim) = (activity, claim);
                runner.prepare_private_fork(&session, &record).await
            })
            .await
            .map_err(|_| Refusal::transient("the fork's preparation did not finish"))??;
        } else if let Err(refusal) = host.prepare(self, &session, &record).await {
            forget();
            return Err(refusal);
        }
        tracing::info!(target: "runner", session = %session_ref, fork = %fork_id, %child,
            "a fork was prepared");
        Ok(serde_json::to_value(ForkPrepareReply::new(fork_id)).expect("a reply is JSON"))
    }

    async fn prepare_private_fork(
        &self,
        session: &SessionRecord,
        record: &ForkRecord,
    ) -> Result<(), Refusal> {
        let host = self.fork_host_of(record).ok_or_else(unsupported)?;
        let result = match host.prepare(self, session, record).await {
            Ok(()) => self
                .store
                .read(&record.session_ref, |tx| {
                    tx.fork::<ForkRecord>(&record.fork_id)
                })
                .map_err(Refusal::from)
                .and_then(|current| {
                    current
                        .filter(|fork| {
                            !fork.revoked
                                && fork.ended_at_ms.is_none()
                                && fork.finished_at_ms.is_none()
                                && !fork.child_deleted
                                && host.forks().now_ms() < fork.expires_at()
                        })
                        .map(|_| ())
                        .ok_or_else(|| Refusal::not_owner(None))
                }),
            Err(error) => Err(error),
        };
        if result.is_err() {
            // Keep the row until retirement can confirm the sidecar is gone, even
            // if saving or rolling back the publication failed.
            let retired = self.store.write(&record.session_ref, |tx| {
                if let Some(mut fork) = tx.fork::<ForkRecord>(&record.fork_id)? {
                    fork.revoked = true;
                    tx.put_fork(&fork.fork_id, &fork.child, &fork)?;
                }
                Ok(())
            });
            if let Err(error) = retired {
                tracing::warn!(target: "runner", fork = %record.fork_id, %error, "could not retire a failed fork preparation");
            }
        }
        result
    }

    /// The fork `fork_id` on the route's session, when `binding`'s caller prepared it and
    /// it isn't revoked. Any other fork is unknown to this caller.
    fn fork_of_caller(&self, binding: &Binding, fork_id: &str) -> Result<ForkRecord, Refusal> {
        let principal = principal(binding).ok_or_else(unknown_fork)?;
        let session_ref = binding.session_ref()?;
        self.store
            .read(&session_ref, |tx| tx.fork::<ForkRecord>(fork_id))?
            .filter(|fork| {
                fork.session_ref == session_ref
                    && crate::module_identity::same_module(&fork.principal, &principal)
                    && !fork.revoked
            })
            .ok_or_else(unknown_fork)
    }

    /// `session.fork_ask {fork_id, ask_id, question}`, decided in the contract's order: the
    /// caller and revocation, a stored answer, a question in flight, expiry and end, then
    /// a new attempt, whose base and account are checked when its model request is asked
    /// for.
    pub async fn fork_ask(&self, binding: &Binding, params: &Value) -> Result<Value, Refusal> {
        self.fork_ask_until(
            binding,
            params,
            tokio::time::Instant::now() + std::time::Duration::from_secs(60),
        )
        .await
    }

    pub(super) async fn fork_ask_until(
        &self,
        binding: &Binding,
        params: &Value,
        deadline: tokio::time::Instant,
    ) -> Result<Value, Refusal> {
        if let Some(off) = self.switched_off(binding.harness(), Wanted::Other) {
            // Only the fork's own caller is told. A repeated question is refused too, although
            // its answer is stored: which tools it may name is known only with the harness on.
            self.fork_of_caller(binding, params["fork_id"].as_str().unwrap_or_default())?;
            return Err(off);
        }
        let (request, policy) = tools::decode(
            params,
            self.fork_effort_declared(binding.harness()),
            self.fork_tools_on(binding.harness()),
        )?;
        request.check().map_err(Refusal::invalid)?;
        let host = self.fork_host(binding.harness()).ok_or_else(unknown_fork)?;
        let forks = host.forks();
        let fork = self.fork_of_caller(binding, &request.fork_id)?;
        let read_ask = || {
            self.store.read(&fork.session_ref, |tx| {
                tx.fork_ask(&fork.fork_id, &request.ask_id)
            })
        };
        // A stored answer, or a refusal of a reused ask id, never needs the host: it is
        // answered before any other ask's interrupted attempt is carried on, which can wait
        // on the host or on that attempt's turn. An ask still in flight answers nothing
        // here and is decided below, once recovery has had its turn.
        if let Some(stored) = read_ask()? {
            if let Some(answer) = AskRecord::replay(&stored, &request, &policy)? {
                return Ok(answer);
            }
        }
        // A move must not freeze the head between the attempt write and the answer
        // write, even while the fork is waiting on its host or a model.
        let owner_session = self
            .session(&fork.session_ref)?
            .map(Box::new)
            .ok_or_else(unknown_fork)?;
        Box::pin(self.check_parent(&fork.session_ref, &owner_session)).await?;
        drop(owner_session);
        let _activity =
            self.move_activity(&fork.session_ref, crate::agent_data::freeze::Work::Write)?;
        self.fork_recover(host, &fork).await?;
        if let Some(payer) = self.payer() {
            payer.observe_fork(&fork);
        }
        if let Some(stored) = read_ask()? {
            if let Some(answer) = AskRecord::replay(&stored, &request, &policy)? {
                return Ok(answer);
            }
        }
        let Some(mut claim) = forks.claim(&fork.fork_id) else {
            return Err(Refusal::new(
                errors::FORK_BUSY,
                "another question is in flight on this fork",
                None,
            ));
        };
        // Read again under the claim: an ask that finished meanwhile moved the fork's
        // idle clock and branch, or ended it.
        let fork = self.fork_of_caller(binding, &request.fork_id)?;
        let stored = read_ask()?;
        if let Some(stored) = &stored {
            if let Some(answer) = stored.replay(&request, &policy)? {
                return Ok(answer);
            }
        }
        let now = forks.now_ms();
        if now >= fork.expires_at() {
            return Err(unknown_fork());
        }
        if fork.ended_at_ms.is_some() {
            return Err(Refusal::new(errors::FORK_ENDED, "the fork has ended", None));
        }
        if let Some(session) = self.session(&fork.session_ref)? {
            self.check_fork_program(&session).await?;
        }
        self.check_fork_catalog(binding.harness(), &fork).await?;
        let attempt = stored.as_ref().map_or(0, |ask| ask.attempts) + 1;
        let run_id = format!("fork_run_{}", uuid::Uuid::new_v4().simple());
        let question_mid = host.question_entry(&request.ask_id);
        let effort_hint = self.fork_effort_hint(binding.harness(), &fork.model, request.effort);
        let effort_change = if let Some(hint) = effort_hint {
            host.effort_change(self, &fork, hint).await
        } else {
            None
        };
        let mut flight_record = FlightRecord::new(attempt, run_id.clone(), question_mid.clone());
        flight_record.effort_hint = effort_hint;
        flight_record.effort_change = effort_change;
        let in_flight = AskRecord {
            question: request.question.clone(),
            effort: request.effort,
            policy: policy.clone(),
            attempts: attempt,
            answer: None,
            written: None,
            run_id: None,
            flight: Some(flight_record.clone()),
        };
        self.store.write(&fork.session_ref, |tx| {
            // Preparing the effort hint can wait on the host. Serialize admission with
            // fork_end here so only an ask recorded before the fork closes can carry on.
            let Some(current) = tx
                .fork::<ForkRecord>(&fork.fork_id)?
                .filter(|fork| !fork.revoked)
            else {
                return Ok(Err(unknown_fork()));
            };
            if forks.now_ms() >= current.expires_at() {
                return Ok(Err(unknown_fork()));
            }
            if current.ended_at_ms.is_some() {
                return Ok(Err(Refusal::new(
                    errors::FORK_ENDED,
                    "the fork has ended",
                    None,
                )));
            }
            tx.put_fork_ask(&fork.fork_id, &request.ask_id, &in_flight)?;
            Ok(Ok(()))
        })??;
        let flight = host.flight(
            self,
            &fork,
            &request.ask_id,
            &request.question,
            &flight_record,
        );
        if self.takes_spend_check_waits() {
            let _ = flight
                .spend_deadline
                .set(deadline.min(tokio::time::Instant::now() + forks.ask_limit()));
        }
        if policy.enabled() {
            let run = tools::ToolRun::new(
                &flight,
                policy,
                tokio::time::Instant::now() + forks.ask_limit(),
            );
            let _ = flight.tool_run.set(Arc::new(run));
        }
        claim.fly(flight.clone());
        // The refusal that ended the ask after requests of it had been paid for.
        let mut ended_by = None;
        let outcome = if let Some(run) = flight.tool_run.get() {
            // Revocation may have won before the claim started flying. An ordinary end
            // instead leaves this admitted ask in flight.
            if self.fork_of_caller(binding, &fork.fork_id).is_err() {
                run.close(tools::RunClose::Stopped);
            }
            let turn = host.turn(self, &fork, &flight, &request.question);
            tokio::pin!(turn);
            let outcome = tokio::select! {
                biased;
                _ = run.stopped() => {
                    // Interrupt first, then let the same turn deliver the usage of the
                    // request it was already making. The caller that signaled the stop
                    // does not join this wait.
                    let _ = tokio::time::timeout_at(run.report_deadline(), async {
                        host.interrupt(self, &fork).await;
                        (&mut turn).await
                    }).await;
                    Ok(ForkReply::failed(RunUsage::new()))
                }
                outcome = &mut turn => outcome,
            };
            let closed = run.close(tools::RunClose::Finished);
            run.seal_reports();
            // A spending limit met by a later request comes after requests that were paid for.
            // The ask then answers a failed reply with their usage and the reason, never a
            // refusal, which would say that nothing was spent.
            let over_limit = flight.refusal().filter(spending::is_budget_refusal);
            if let Some(refusal) = &over_limit {
                tracing::warn!(target: "budget", fork = %fork.fork_id, ask = %request.ask_id,
                    steps = flight.steps(), limit = ?refusal.detail,
                    "a side question ended at the spending limit");
            }
            // A refusal for the model catalog names no step that went out: a flight takes none
            // after its first.
            let refused_late = || {
                outcome
                    .as_ref()
                    .err()
                    .filter(|refusal| {
                        refusal.code != errors::CATALOG_WITHDRAWN && flight.steps() != 0
                    })
                    .cloned()
            };
            ended_by = over_limit.or_else(refused_late);
            if closed == tools::RunClose::Stopped {
                ended_by = None;
                Ok(ForkReply::failed(RunUsage::new()))
            } else if ended_by.is_some() {
                Ok(ForkReply::failed(RunUsage::new()))
            } else {
                outcome.map(|reply| run.finish_reply(&flight, reply))
            }
        } else if matches!(
            binding.harness(),
            crate::runner::host::CLAUDE_CODE
                | crate::runner::host::PI
                | crate::runner::host::ANTIGRAVITY
        ) && self.fork_of_caller(binding, &fork.fork_id).is_err()
        {
            // A revocation before the flight was published had no stop handle to signal.
            Ok(ForkReply::failed(RunUsage::new()))
        } else {
            host.turn(self, &fork, &flight, &request.question).await
        };
        if let Some(admitted) = flight.take_admission() {
            self.fork_release(&admitted.module, &admitted.admission_id, &run_id);
        }
        let unchecked = flight
            .refusal()
            .filter(|refusal| crate::runner::spend_wait::is_wait_error(&refusal.code));
        let outcome = match unchecked {
            // A host may only report a failed turn. If nothing was sent, answer
            // with the refusal so the caller can retry the same question.
            Some(refusal) if flight.steps() == 0 => Err(refusal),
            Some(refusal) => {
                ended_by = Some(refusal);
                Ok(ForkReply::failed(RunUsage::new()))
            }
            None => outcome,
        };
        let mut decided = match outcome {
            // A refusal is never stored; only the attempt it took is counted.
            Err(refusal) => {
                let unasked = stored.is_none() && refusal.code == errors::CATALOG_WITHDRAWN;
                self.fork_refused_attempt(&fork, &request.ask_id, &run_id, unasked)?;
                tracing::info!(target: "runner", fork = %fork.fork_id, ask = %request.ask_id,
                    attempt, code = %refusal.code, "a fork's question was refused");
                return Err(refusal);
            }
            Ok(reply) => decide_reply(&question_mid, reply),
        };
        decided.reply.error =
            ended_by.map(|why| crate::runner::causes::ended_side_question(why, binding.harness()));
        let revoked = self.fork_answered(host, &fork, &request.ask_id, &run_id, &mut decided)?;
        drop(claim);
        // The fork was revoked (its caller dropped from the head's plan) while its question
        // was in flight: the answer is stored, but this call is told the fork is gone.
        if revoked {
            return Err(unknown_fork());
        }
        Ok(serde_json::to_value(&decided.reply).expect("an answer is JSON"))
    }

    /// Store the answer and advance the fork's branch and idle clock in one write.
    /// For a tool-aware run, the stored reports supply usage and have already queued
    /// any payer rows. A legacy host-billed answer queues its single row here.
    pub fn fork_answered(
        &self,
        host: &dyn ForkHost,
        fork: &ForkRecord,
        ask_id: &str,
        run_id: &str,
        decided: &mut Decided,
    ) -> Result<bool, Refusal> {
        let now = host.forks().now_ms();
        let revoked = self.store.write(&fork.session_ref, |tx| {
            let Some(mut ask) = tx.fork_ask::<AskRecord>(&fork.fork_id, ask_id)? else {
                return Ok(true);
            };
            let Some(record) = ask.flight.take().filter(|record| record.run_id == run_id) else {
                return Ok(true);
            };
            if ask.policy.enabled() {
                decided.reply.usage = record.usage();
            } else if let Some(row) = &mut decided.payer {
                row.admission_id = record
                    .budget_hold
                    .as_ref()
                    .map(|hold| hold.admission_id.clone());
                tx.payer_fork_answer(row)?;
            }
            tx.owe_fork_budget_release(&record, decided.reply.finish != ForkFinish::ModelError)?;
            // The head's requests show the model a number before each message, and a fork's
            // request begins with the head's. The model copies such numbers into its answer.
            if tx.cleans_replies()? {
                let cleaned = crate::neutral::reply_text::clean(&decided.reply.answer);
                if cleaned != decided.reply.answer {
                    ask.written = Some(std::mem::replace(&mut decided.reply.answer, cleaned));
                }
            }
            ask.answer = Some(decided.reply.clone());
            ask.run_id = Some(run_id.to_owned());
            tx.put_fork_ask(&fork.fork_id, ask_id, &ask)?;
            let Some(mut current) = tx.fork::<ForkRecord>(&fork.fork_id)? else {
                return Ok(true);
            };
            current.branch.extend(decided.kept.iter().cloned());
            current.active_at_ms = now;
            if decided.ends && current.ended_at_ms.is_none() {
                current.ended_at_ms = Some(now);
            }
            tx.put_fork(&current.fork_id, &current.child, &current)?;
            Ok(current.revoked)
        })?;
        tracing::info!(target: "runner", fork = %fork.fork_id, ask = %ask_id,
            run = %run_id, finish = %decided.reply.finish.as_str(),
            input_tokens = ?decided.reply.usage.input_tokens,
            cached_input_tokens = ?decided.reply.usage.cached_input_tokens,
            "a fork's question was answered");
        Ok(revoked)
    }

    /// `session.fork_end {fork_id}` closes admission. A question already in flight
    /// finishes and its answer is stored, just as on idle expiry.
    pub(super) async fn fork_end(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let request: fork_answer::ForkEndRequest = strict(params, &["fork_id"])?;
        let host = self.fork_host(binding.harness()).ok_or_else(unknown_fork)?;
        let fork = self.fork_of_caller(binding, &request.fork_id)?;
        self.fork_recover(host, &fork).await?;
        let now = host.forks().now_ms();
        self.store.write(&fork.session_ref, |tx| {
            if let Some(mut current) = tx.fork::<ForkRecord>(&fork.fork_id)? {
                if current.ended_at_ms.is_none() {
                    current.ended_at_ms = Some(now);
                    tx.put_fork(&current.fork_id, &current.child, &current)?;
                }
            }
            Ok(())
        })?;
        Ok(serde_json::to_value(ForkEndReply::new(request.fork_id)).expect("a reply is JSON"))
    }

    /// Close an interrupted tool-aware ask without resuming its model or tool sends.
    /// Otherwise let the legacy host recover the attempt on its own.
    pub(super) async fn fork_recover(
        &self,
        host: &dyn ForkHost,
        fork: &ForkRecord,
    ) -> Result<(), Refusal> {
        let forks = host.forks();
        if forks.busy(&fork.fork_id) {
            return Ok(());
        }
        let asks: Vec<(String, AskRecord)> = self
            .store
            .read(&fork.session_ref, |tx| tx.fork_asks(&fork.fork_id))?;
        if !asks.iter().any(|(_, ask)| ask.flight.is_some()) {
            return Ok(());
        }
        let _activity =
            self.move_activity(&fork.session_ref, crate::agent_data::freeze::Work::Write)?;
        for (ask_id, _) in asks.into_iter().filter(|(_, ask)| ask.flight.is_some()) {
            // Another call carries this attempt on already.
            let Some(mut claim) = forks.claim(&fork.fork_id) else {
                return Ok(());
            };
            let Some(ask) = self.store.read(&fork.session_ref, |tx| {
                tx.fork_ask::<AskRecord>(&fork.fork_id, &ask_id)
            })?
            else {
                continue;
            };
            let Some(record) = ask.flight.clone() else {
                continue;
            };
            if ask.policy.enabled() {
                if let Some((admission, module)) = &record.admission {
                    self.fork_release(module, admission, &record.run_id);
                }
                self.fork_withdraw_recovered(record.calls);
                let mut failed =
                    decide_reply(&record.question_mid, ForkReply::failed(RunUsage::new()));
                self.fork_answered(host, fork, &ask_id, &record.run_id, &mut failed)?;
                continue;
            }
            let (flight, outcome) = host
                .resume(self, fork, &ask_id, &ask, &record, &mut claim)
                .await?;
            // The attempt's admission, admitted again here or recorded by the last
            // instance under the same id, is released once.
            match flight.take_admission() {
                Some(admitted) => {
                    self.fork_release(&admitted.module, &admitted.admission_id, &record.run_id)
                }
                None => {
                    if let Some((admission, module)) = &record.admission {
                        self.fork_release(module, admission, &record.run_id);
                    }
                }
            }
            match outcome {
                Ok(reply) => {
                    self.fork_answered(
                        host,
                        fork,
                        &ask_id,
                        &record.run_id,
                        &mut decide_reply(&record.question_mid, reply),
                    )?;
                }
                // As for a live ask: a refusal is never stored, only the attempt counted.
                Err(refusal) => {
                    self.fork_refused_attempt(fork, &ask_id, &record.run_id, false)?;
                    tracing::info!(target: "runner", fork = %fork.fork_id, ask = %ask_id,
                        code = %refusal.code, "a fork's question carried on at restart was refused");
                }
            }
            drop(claim);
        }
        Ok(())
    }

    /// The watcher's pass over every fork (`Runner::sweep`). A fork that takes no more
    /// questions (ended, expired or revoked) and has none in flight is marked finished,
    /// which declares its session done for billing. Then its host removes what it keeps
    /// of the fork ([`ForkHost::end`]); OpenCode 2 deletes the child session only once
    /// Astrocyte has read it. The fork's records go once that is done and its answers have
    /// been kept an hour.
    pub async fn fork_retention(&self) {
        let Ok(records) = self.store.read("", |tx| tx.all_forks::<ForkRecord>()) else {
            return;
        };
        for mut fork in records {
            let Some(host) = self.fork_host_of(&fork) else {
                self.fork_retention_without_host(fork);
                continue;
            };
            let forks = host.forks();
            if forks.busy(&fork.fork_id) {
                continue;
            }
            if fork.finished_at_ms.is_none() {
                let now = forks.now_ms();
                if !fork.revoked && fork.finished_at(now).is_none() {
                    continue;
                }
                // A question in flight at a restart carries on first, on its own claim and
                // in the background, since its turn may run for minutes: this fork is
                // finished by a later pass, once that question is answered. One recovery
                // runs at a time, and one that failed (its host unreachable, say) waits
                // before the next pass starts another.
                let in_flight = self
                    .store
                    .read(&fork.session_ref, |tx| {
                        tx.fork_asks::<AskRecord>(&fork.fork_id)
                    })
                    .is_ok_and(|asks| asks.iter().any(|(_, ask)| ask.flight.is_some()));
                if in_flight {
                    if let Some(runner) = self.self_ref.upgrade() {
                        if forks.recover_start(&fork.fork_id, now) {
                            let fork = fork.clone();
                            let forks = forks.clone();
                            tokio::spawn(async move {
                                let failed = match runner.fork_host_of(&fork) {
                                    Some(host) => runner.fork_recover(host, &fork).await.is_err(),
                                    None => false,
                                };
                                forks.recover_ended(&fork.fork_id, forks.now_ms(), failed);
                            });
                        }
                    }
                    continue;
                }
                let Ok(Some(current)) = self
                    .store
                    .read(&fork.session_ref, |tx| tx.fork::<ForkRecord>(&fork.fork_id))
                else {
                    continue;
                };
                fork = current;
                if !fork.revoked && fork.finished_at(now).is_none() {
                    continue;
                }
                fork.finished_at_ms = Some(now);
                if self
                    .write_fork(&fork.session_ref, |tx| {
                        tx.put_fork(&fork.fork_id, &fork.child, &fork)
                    })
                    .is_err()
                {
                    continue;
                }
                forks.forget_tool_catalog(&fork.fork_id);
            }
            if !fork.child_deleted {
                if !host.end(self, &fork).await {
                    continue;
                }
                fork.child_deleted = true;
                if self
                    .write_fork(&fork.session_ref, |tx| {
                        tx.put_fork(&fork.fork_id, &fork.child, &fork)
                    })
                    .is_err()
                {
                    continue;
                }
                let _ = self.publish_billing(None);
            }
            let finished = fork.finished_at_ms.unwrap_or_default();
            if forks.now_ms().saturating_sub(finished) >= ANSWERS_KEPT_MS {
                let _ = self.write_fork(&fork.session_ref, |tx| tx.remove_fork(&fork.fork_id));
            }
        }
    }

    /// [`Self::fork_retention`] for a fork whose host this module no longer serves (its
    /// harness was disabled, say). With no question in flight, a fork billed for the
    /// model usage the module recorded can finish without its host. A Pi, Claude Code or
    /// Antigravity fork's saved base has to go before the fork's records can be removed. A fork whose
    /// child session is on the OpenCode 2 server, or with a question in flight, stays as
    /// it is: only its host can carry the question on, or delete the child. Astrocyte, the
    /// billing module, reads that child's spend from the server only while the host's
    /// billing roots file (the list of session folders it may read) lists the fork's record.
    fn fork_retention_without_host(&self, mut fork: ForkRecord) {
        if !billed_by_rows(&fork.child) {
            return;
        }
        let now = state::clock_ms();
        let finishing = fork.finished_at_ms.is_none();
        if finishing {
            if !fork.revoked && fork.finished_at(now).is_none() {
                return;
            }
            let in_flight = self
                .store
                .read(&fork.session_ref, |tx| {
                    tx.fork_asks::<AskRecord>(&fork.fork_id)
                })
                .map(|asks| asks.iter().any(|(_, ask)| ask.flight.is_some()));
            if !matches!(in_flight, Ok(false)) {
                return;
            }
            fork.finished_at_ms = Some(now);
        }
        // Such a fork keeps its base in a private file beside the head's session files; it
        // goes before the fork's records can be removed.
        let removing_base = !fork.child_deleted;
        let removed = !removing_base
            || if pi::is_fork_session(&fork.child) {
                pi::remove_base(self, &fork)
            } else if antigravity::is_fork_session(&fork.child) {
                antigravity::erase_base(self, &fork)
            } else {
                claude_code::erase_base(self, &fork)
            };
        if !removed {
            return;
        }
        if finishing || removing_base {
            fork.child_deleted = true;
            if self
                .write_fork(&fork.session_ref, |tx| {
                    tx.put_fork(&fork.fork_id, &fork.child, &fork)
                })
                .is_err()
            {
                return;
            }
        }
        let finished = fork.finished_at_ms.unwrap_or_default();
        if now.saturating_sub(finished) >= ANSWERS_KEPT_MS {
            let _ = self.write_fork(&fork.session_ref, |tx| tx.remove_fork(&fork.fork_id));
        }
    }

    /// Release a fork attempt's routing admission.
    pub(super) fn fork_release(&self, module: &str, admission_id: &str, run_id: &str) {
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if let Some(relay) = relay {
            relay.fork_release(module, admission_id, run_id);
        }
    }

    pub fn fork_routing_unused(&self, flight: &Flight, value: &Value) {
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let (Some(relay), Some(ask)) = (relay, value["ask"].as_str()) else {
            return;
        };
        let Some(admitted) = flight.take_unused_admission(ask) else {
            return;
        };
        relay.fork_unused(&admitted.module, &admitted.admission_id, &flight.run_id);
        // Clear ownership in the same write that owes the release, so recovery cannot
        // enqueue it again after the worker has sent it.
        if let Err(error) = self.store.write_past_gate(&flight.session_ref, |tx| {
            tx.update_fork_flight(flight, |tx, record| {
                let matches = record.admission.as_ref().is_some_and(|(id, _)| id == ask);
                if matches {
                    record.admission = None;
                    record.paid_credits = false;
                    if let Some(hold) = record.budget_hold.take() {
                        tx.owe_unused_hold(&hold)?;
                    }
                }
                Ok(matches)
            })
        }) {
            tracing::warn!(target: "routing", admission_id = ask, %error,
                "could not forget the returned fork admission in the runner store");
        }
    }

    /// The flight of attempt `attempt` (`run_id`) of ask `ask_id` on `fork`, whose question
    /// is message `question_mid`: what the plugin is told to build the attempt's model
    /// request (`ForkStep` in opencode2-plugin/thalamus/wire.ts). The request's base is the
    /// plugin's own (`runner::fork`); the module names it, lists the fork's earlier
    /// questions and answers, and gives the head's output cap.
    pub fn fork_flight(
        &self,
        fork: &ForkRecord,
        ask_id: &str,
        record: &FlightRecord,
    ) -> Arc<Flight> {
        let session = self.session(&fork.session_ref).ok().flatten();
        let mut step = json!({
            "id": fork.fork_id,
            "head": fork.head,
            "at": fork.at,
            "based_at_ms": fork.based_at_ms,
            "branch": fork.branch,
            "question": record.question_mid,
        });
        let cap = session.as_ref().and_then(|session| {
            crate::runner::run_params::of_session(&session.frozen).max_output_tokens
        });
        if let Some(cap) = cap {
            step["limits"] = json!({"max_output_tokens": cap});
        }
        // The child session is offered the tools of the head's plan in force, so that
        // OpenCode has each of them registered there; the fork's request itself goes out
        // with the tools the head's request carried, which the plugin kept.
        let mut surface = session
            .as_ref()
            .map(crate::runner::session_change::surface)
            .unwrap_or_default();
        crate::runner::pre_tool::serve_waits(&mut surface);
        let tools = json!({
            "managed": true,
            "system_text": surface["system_text"],
            "tools": surface["tools"],
        });
        let mut flight = Flight::of(fork, ask_id, record, step, tools);
        if flight.route_decision_id.is_none() {
            if let Some(session) = session
                .as_ref()
                .filter(|session| crate::runner::routing::gateway_owns_accounts(&session.harness))
            {
                // Older fork records may lack the base run's routing decision.
                // Recover it from the frozen base entry before asking for an account.
                match self.store.snapshot(&fork.session_ref, |tx| {
                    let Some(run) = tx
                        .entry_index_by_mid(&session.lineage, &fork.at)?
                        .and_then(|entry| entry.run_id)
                    else {
                        return Ok(None);
                    };
                    Ok(tx
                        .run_state::<RunRecord>(&run)?
                        .and_then(|run| run.route_decision_id))
                }) {
                    Ok(decision) => flight.route_decision_id = decision,
                    Err(_) => flight.refuse(fork_decision_refused()),
                }
            }
        }
        Arc::new(flight.with_effort(record.effort_change.clone()))
    }

    /// Legacy OpenCode callback: the tool-free protocol has no run identity on this path.
    pub async fn fork_step(&self, flight: &Arc<Flight>) -> Value {
        if flight.tool_run.get().is_some() {
            return json!({"managed": true, "refused": NOT_ASKING});
        }
        self.fork_step_legacy(flight).await
    }

    async fn fork_step_legacy(&self, flight: &Arc<Flight>) -> Value {
        if flight.step() > 1 {
            return json!({"managed": true, "refused": STEP_LIMIT});
        }
        // The base is gone once the head no longer holds the message it was named by: a
        // person undid the turn, or the head's history was cut. The plugin keeps the
        // base's messages for the fork's life and can't see either, so it is refused
        // here, before any model call.
        if !self.fork_base_stands(flight) {
            let refusal = base_unavailable("the head no longer holds the fork's base");
            let code = refusal.code.clone();
            flight.refuse(refusal);
            return json!({"managed": true, "refused": code});
        }
        let checked = self
            .fork_admit_live(flight)
            .await
            .and_then(|()| self.fork_grant_legacy_step(flight));
        if let Err(refusal) = checked {
            let code = refusal.code.clone();
            flight.refuse(refusal);
            return json!({"managed": true, "refused": code});
        }
        self.fork_step_answer(flight)
    }

    /// Grant a send only to the run that is still flying on this fork. Base and
    /// routing admission belong to the first send, not to the continuations.
    pub async fn fork_step_for(&self, harness: &str, fork_id: &str, run_id: &str) -> Value {
        let not_asking = || json!({"managed": true, "refused": NOT_ASKING});
        let Some(flight) = self.fork_run_flight(harness, fork_id, run_id) else {
            return not_asking();
        };
        let Some(run) = flight.tool_run.get() else {
            return self.fork_step_legacy(&flight).await;
        };
        let _gate = run.step_gate.lock().await;
        if !run.is_live(fork_id, run_id) {
            return not_asking();
        }
        if let Some(refusal) = flight.refusal().filter(|refusal| {
            spending::is_budget_refusal(refusal)
                || crate::runner::spend_wait::is_wait_error(&refusal.code)
                || refusal.code == "routing_decision_refused"
        }) {
            return json!({"managed": true, "refused": refusal.code, "detail": refusal.detail});
        }
        let limit = if run.policy.allowed_tools.is_some() {
            tools::LAST_STEP
        } else {
            1
        };
        if flight.steps() >= limit {
            return json!({"managed": true, "refused": STEP_LIMIT});
        }
        let (checked_hold, checked_admission) = if flight.steps() == 0 {
            let admission = flight
                .gate
                .get_or_init(|| async {
                    if !self.fork_base_stands(&flight) {
                        return Err(base_unavailable("the head no longer holds the fork's base"));
                    }
                    self.fork_admit_live(&flight).await
                })
                .await;
            if let Err(refusal) = admission {
                flight.refuse(refusal.clone());
                return json!({"managed": true, "refused": refusal.code});
            }
            (None, None)
        } else {
            if flight.route_decision_id.is_some()
                && flight.admitted().is_none_or(|admitted| {
                    admitted
                        .decision_lease_until_ms
                        .is_none_or(|until| self.now() >= until)
                })
            {
                let refusal = fork_decision_refused();
                flight.refuse(refusal.clone());
                return json!({"managed": true, "refused": refusal.code, "detail":refusal.detail});
            }
            let admission = flight.admitted().map(|admitted| admitted.admission_id);
            match self.check_fork_spend(&flight, run.deadline).await {
                Ok(hold) => (hold, admission),
                Err(refusal) => {
                    let code = refusal.code.clone();
                    let detail = refusal.detail.clone();
                    flight.refuse(refusal);
                    return json!({"managed": true, "refused": code, "detail": detail});
                }
            }
        };
        let step = match run.grant_step(
            self,
            &flight,
            checked_hold.as_ref(),
            checked_admission.as_deref(),
        ) {
            Ok(Some(step)) => step,
            Ok(None) => return not_asking(),
            Err(refusal) => {
                let code = refusal.code.clone();
                flight.refuse(refusal);
                return json!({"managed": true, "refused": code});
            }
        };
        let mut answer = self.fork_step_answer(&flight);
        answer["managed"] = json!(true);
        answer["fork_id"] = json!(fork_id);
        answer["run_id"] = json!(run_id);
        answer["step"] = json!(step);
        if step == tools::LAST_STEP {
            answer["append"] = json!(tools::FINAL_INSTRUCTION);
        }
        answer
    }

    fn fork_step_answer(&self, flight: &Flight) -> Value {
        let mut answer = flight.tools.clone();
        answer["fork"] = flight.step.clone();
        if let Some(change) = &flight.effort_change {
            answer["effort"] = change.marker();
            flight.effort_sent();
        }
        #[cfg(any(test, feature = "test-seams"))]
        if let Some(host) = self.fork_host(crate::runner::host::OPENCODE2) {
            host.forks().observe_effort_handoff(&answer);
        }
        answer
    }

    /// Answer the plugin what a fork's base is rendered from when the plugin kept none
    /// of the head's requests: its instance was unloaded after an idle hour, or the server
    /// was replaced, and the head has sent nothing since. The head's own next request
    /// would be rendered in full from its stored messages then, and the base is rendered
    /// the same way, from what this answers: the head's system text and tools, and the
    /// plan, notes and lowering rules its last request went out under.
    ///
    /// Those are what is in force now: a view or a plan change handed over since the
    /// head's last request waits for its next one. Nothing of the head changes here, except
    /// that a chat which has just changed its harness gets its first view: no messages are
    /// taken in, its provider is sent nothing, no other view is applied, no send lands and no
    /// request is recorded. `model` is the model the fork's request goes to, which is the
    /// head's.
    ///
    /// Refused `fork_base_unavailable` when the head has stored a message since the fork
    /// was prepared: its stored messages then hold more than the base, and it will soon
    /// have sent a request the plugin keeps. The plugin asks only before a fork's first
    /// question, so this is not one of the fork's model requests.
    pub async fn fork_base(&self, flight: &Flight, model: Option<&str>) -> Value {
        match self.fork_base_surface(flight, model).await {
            Ok(surface) => surface,
            Err(refusal) => {
                tracing::info!(target: "runner", fork = %flight.fork_id, code = %refusal.code,
                    refusal_message = %refusal.message, "a fork's base could not be rebuilt from its head's stored messages");
                json!({"managed": true, "refused": refusal.code})
            }
        }
    }

    async fn fork_base_surface(
        &self,
        flight: &Flight,
        model: Option<&str>,
    ) -> Result<Value, Refusal> {
        let head = flight.session_ref.as_str();
        let session = self
            .session(head)?
            .ok_or_else(|| base_unavailable("the fork's head is gone"))?;
        let newest = self
            .store
            .read(head, |tx| tx.newest_host_mid(&session.lineage))?;
        if newest.as_deref() != flight.step["at"].as_str() {
            return Err(base_unavailable(
                "the head has stored messages since the fork was prepared",
            ));
        }
        let mut surface = self.surface_in_effect(head).await?;
        crate::runner::pre_tool::serve_waits(&mut surface);
        surface["managed"] = json!(true);
        if session.harness == crate::runner::host::PI {
            self.answer_message_exclusions(head, &mut surface)?;
        }
        match self.plan_for_fork(head, &session).await? {
            Some((plan, view_version, render_epoch)) => {
                surface["plan"] = serde_json::to_value(&plan).map_err(crate::Error::from)?;
                surface["view_version"] = json!(view_version);
                surface["render_epoch"] = json!(render_epoch);
            }
            // A head without a compaction provider renders from its own messages, with
            // the sends its history put on tool results and without the signed reasoning
            // its signed floor retired, as its own requests do.
            None => {
                let rides = self.request_ride_plan(head)?;
                let drops = self.floor_drops(head, None).await?;
                if let Some(plan) =
                    crate::runner::request_rides::RidePlan::with_drops(rides, &drops)
                {
                    surface["ride_plan"] =
                        serde_json::to_value(&plan).map_err(crate::Error::from)?;
                }
            }
        }
        self.answer_turn_notes(head, &mut surface, model)?;
        self.answer_plan_notes(head, &mut surface)?;
        Ok(surface)
    }

    /// Whether the head still holds, on its current history line, the message `flight`'s
    /// fork was prepared at. A head or a line that can't be read is one that doesn't.
    pub fn fork_base_stands(&self, flight: &Flight) -> bool {
        let Some(at) = flight.step["at"].as_str().filter(|at| !at.is_empty()) else {
            return false;
        };
        let Ok(Some(session)) = self.session(&flight.session_ref) else {
            return false;
        };
        self.store
            .read(&flight.session_ref, |tx| {
                tx.entry_ordinal(&session.lineage, at)
            })
            .is_ok_and(|ordinal| ordinal.is_some())
    }

    /// The fork attempt's own routing admission (llm-runner `fork_answer.routing_admission`
    /// and `fork_answer.account_pin`): routing must answer the head's frozen account,
    /// credential and standard tier, or the attempt is refused before any model call. When
    /// the module doesn't know the head's account, because it has restarted since the head's
    /// last request, there is nothing to pin, and routing's own choice is taken: a fork never
    /// goes out on an account of the plugin's choice while there is a router.
    pub(super) async fn fork_admit(&self, flight: &Flight) -> Result<(), Refusal> {
        if let Some(refusal) = flight
            .refusal()
            .filter(|refusal| refusal.code == "routing_decision_refused")
        {
            return Err(refusal);
        }
        let decision = flight.route_decision_id.as_deref();
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let Some(relay) = relay else {
            return if decision.is_some() {
                Err(fork_decision_refused())
            } else {
                Ok(())
            };
        };
        let Some((mut provider, model)) = flight.route() else {
            return Err(held(None));
        };
        let account = flight.account.as_ref();
        if account.is_none() {
            // The host names a company gateway's model by the provider it serves. Routing knows
            // the gateway by its own name, which the chat's model has.
            let session = self.session(&flight.session_ref)?;
            let chosen = session
                .as_ref()
                .and_then(crate::runner::model_unavailable::selected);
            let chosen = chosen.map(crate::runner::provider_names::fleet_model);
            if let Some(chosen) = chosen.filter(|chosen| {
                chosen.id == model && self.served_provider(&chosen.provider) == provider
            }) {
                provider = chosen.provider;
            }
        }
        let head_key = account.map_or(&flight.session_ref, |account| &account.head_key);
        let conversation_key = keys::conversation_key(&flight.fork_id, head_key);
        let admission_id = keys::admission_id(&flight.fork_id, &flight.ask_id, flight.attempt);
        let requested = account.map(|account| crate::routing::Choice {
            account_id: account.account_id.clone(),
            credential_id: account.credential_id.clone(),
            paid_credits: false,
            method: None,
            provider: None,
        });
        let account_id = account.map_or("unknown", |account| account.account_id.as_str());
        let answer = relay
            .fork_account_for_until(
                crate::routing::ForkAccountRequest {
                    fork_id: &flight.fork_id,
                    run_id: &flight.run_id,
                    head_session: &flight.session_ref,
                    provider: &provider,
                    model: &model,
                    conversation_key: &conversation_key,
                    admission_id: &admission_id,
                    requested: requested.as_ref(),
                },
                flight.spend_deadline.get().copied(),
                decision,
            )
            .await;
        match answer {
            crate::routing::ForkAdmission::Admitted(admitted) => {
                if admitted
                    .decision_lease_until_ms
                    .is_some_and(|until| self.now() >= until)
                {
                    relay.fork_release(&admitted.module, &admitted.admission_id, &flight.run_id);
                    return Err(fork_decision_refused());
                }
                // OpenCode 2 heads take only the standard tier, which routing names by
                // leaving its choice out.
                let differs = |own: fn(&FrozenAccount) -> &str, given: &str| {
                    account.is_some_and(|account| own(account) != given)
                };
                let mismatch = if differs(|own| &own.account_id, &admitted.account.account_id) {
                    Some("account")
                } else if differs(|own| &own.credential_id, &admitted.account.credential_id) {
                    Some("credential")
                } else if admitted
                    .service_tier
                    .as_deref()
                    .is_some_and(|tier| tier != "standard")
                {
                    Some("service_tier")
                } else {
                    None
                };
                // Kept with the ask, so a restart releases it.
                let keep = || -> Result<bool, crate::Error> {
                    if *flight.stop.borrow() {
                        return Ok(false);
                    }
                    let written = self.store.write(&flight.session_ref, |tx| {
                        tx.update_fork_flight(flight, |tx, record| {
                            if let Some(previous) = &record.budget_hold {
                                if admitted
                                    .budget_hold
                                    .as_ref()
                                    .is_none_or(|hold| !hold.same_reservation(previous))
                                {
                                    tx.owe_fork_budget_release(record, false)?;
                                }
                            }
                            record.admission = mismatch
                                .is_none()
                                .then(|| (admitted.admission_id.clone(), admitted.module.clone()));
                            record.budget_hold.clone_from(&admitted.budget_hold);
                            record.paid_credits =
                                mismatch.is_none() && admitted.account.paid_credits;
                            Ok(true)
                        })
                    })?;
                    if written && mismatch.is_none() {
                        flight.admit(admitted.clone());
                    }
                    Ok(written)
                };
                let written = if let Some(run) = flight.tool_run.get() {
                    run.while_live(keep).unwrap_or(Ok(false))
                } else {
                    keep()
                };
                if let Some(mismatch) = mismatch {
                    tracing::warn!(target: "runner", fork = %flight.fork_id, %mismatch,
                        "routing admitted a fork on another account, credential or tier than its head's; the fork is held");
                    relay.fork_release(&admitted.module, &admitted.admission_id, &flight.run_id);
                    if !matches!(written, Ok(true)) {
                        self.owe_losing_fork_hold(flight, &admitted);
                    }
                    return Err(held(Some(mismatch)));
                }
                if !matches!(written, Ok(true)) {
                    relay.fork_release(&admitted.module, &admitted.admission_id, &flight.run_id);
                    self.owe_losing_fork_hold(flight, &admitted);
                    return Err(if written.is_err() {
                        held(None)
                    } else {
                        Refusal::new(NOT_ASKING, "the fork's run has stopped", None)
                    });
                }
                Ok(())
            }
            crate::routing::ForkAdmission::Refused(error) => {
                let code = error["code"].as_str().unwrap_or_default();
                if decision.is_some() && code == "unknown_decision" {
                    return Err(fork_decision_refused());
                }
                if self.takes_spend_check_waits() && crate::runner::spend_wait::is_wait_error(code)
                {
                    return Err(crate::runner::spend_wait::refusal(
                        code == crate::runner::spend_wait::UNSETTLED,
                    ));
                }
                tracing::warn!(target: "runner", fork = %flight.fork_id, routing_code = %code,
                    account = %account_id, "routing refused the head's account to a fork");
                if !HELD_CODES.contains(&code) {
                    return Err(blocked(code));
                }
                let mut detail = error["detail"].as_object().cloned().unwrap_or_default();
                detail.insert("routing_code".into(), json!(code));
                if let Some(seconds) = crate::routing::hold_seconds(&error, crate::now().0) {
                    detail.insert("retry_after_s".into(), json!(seconds));
                    detail.insert("retry_after_secs".into(), json!(seconds as f64));
                }
                Err(account_held(detail))
            }
            crate::routing::ForkAdmission::Unavailable(reason) => {
                tracing::warn!(target: "runner", fork = %flight.fork_id, %reason,
                    "routing didn't answer a fork's account question; the fork is held");
                Err(held(None))
            }
            crate::routing::ForkAdmission::NoRouter if decision.is_some() => {
                Err(fork_decision_refused())
            }
            crate::routing::ForkAdmission::NoRouter => Ok(()),
        }
    }

    /// Refuse a plan whose `fork_callers` isn't a list of distinct non-empty principals,
    /// before anything is written (llm-runner `fork_answer.callers_validation`). A runner
    /// whose harness doesn't declare the group leaves the member as it is.
    pub(in crate::runner) fn fork_check_plan(
        &self,
        binding: &Binding,
        plan: &Value,
    ) -> Result<(), Refusal> {
        let Some(plan) = plan.as_object() else {
            return Ok(());
        };
        fork_answer::check_plan(plan, groups_for_harness(binding.harness()))
            .map_err(Refusal::invalid)
    }

    /// A send, host start or adoption carrying `plan` was accepted: the plan a session was
    /// admitted with names its first fork callers. A later one changes them only through
    /// a refresh, so callers already recorded stay.
    pub(in crate::runner) fn fork_admitted(&self, binding: &Binding, plan: &Value) {
        if !declares_group(binding.harness(), groups::FORK_ANSWER) {
            return;
        }
        let Some(callers) = plan
            .as_object()
            .and_then(|plan| fork_answer::plan_callers(plan).ok())
        else {
            return;
        };
        let Ok(session_ref) = binding.session_ref() else {
            return;
        };
        let written = self.store.write(&session_ref, |tx| {
            if tx.fork_callers()?.is_none() {
                tx.put_fork_callers(&callers)?;
            }
            Ok(())
        });
        if let Err(error) = written {
            tracing::warn!(target: "runner", session = %session_ref, %error,
                "a plan's fork callers couldn't be recorded");
        }
    }

    /// A refresh newly accepting a generation of `plan` names the session's fork callers
    /// from now on, written in the transaction `tx` that accepts the generation. A
    /// principal it drops loses every fork it prepared on the session, permanently: adding
    /// it back later revives none (llm-runner `fork_answer.revocation`). Answers the forks
    /// it revoked, whose questions in flight [`Self::fork_revoked`] stops once the
    /// transaction commits. A repeat of an accepted generation is answered from what was
    /// stored and never reaches this, so an older plan can't put back a caller a later one
    /// removed.
    pub(in crate::runner) fn fork_callers_accepted(
        tx: &crate::runner::store::Tx<'_>,
        harness: &str,
        plan: &Map<String, Value>,
    ) -> rusqlite::Result<Vec<String>> {
        if !declares_group(harness, groups::FORK_ANSWER) {
            return Ok(Vec::new());
        }
        let Ok(callers) = fork_answer::plan_callers(plan) else {
            return Ok(Vec::new());
        };
        tx.put_fork_callers(&callers)?;
        let mut revoked = Vec::new();
        for mut fork in tx.session_forks::<ForkRecord>()? {
            if !fork.revoked && !listed(&callers, &fork.principal) {
                fork.revoked = true;
                tx.put_fork(&fork.fork_id, &fork.child, &fork)?;
                revoked.push(fork.fork_id);
            }
        }
        Ok(revoked)
    }

    /// Stop the questions in flight on forks a refresh revoked
    /// ([`Self::fork_callers_accepted`]).
    pub(in crate::runner) fn fork_revoked(&self, harness: &str, revoked: &[String]) {
        let Some(host) = self.fork_host(harness) else {
            return;
        };
        for fork_id in revoked {
            if let Some(flight) = host.forks().flying(fork_id) {
                if let Some(run) = flight.tool_run.get() {
                    run.close(tools::RunClose::Stopped);
                } else if harness == crate::runner::host::PI {
                    flight.stop.send_replace(true);
                }
            }
        }
    }

    /// Accept `plan`'s fork callers as a refresh's newly accepted generation would, for
    /// tests that don't go through `session.refresh`.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn fork_refreshed(&self, binding: &Binding, plan: &Value) {
        let Some(plan) = plan.as_object() else {
            return;
        };
        let session_ref = binding.session_ref().expect("a session route");
        let revoked = self
            .store
            .write(&session_ref, |tx| {
                Self::fork_callers_accepted(tx, binding.harness(), plan)
            })
            .expect("the fork callers are written");
        self.fork_revoked(binding.harness(), &revoked);
    }

    /// Whether OpenCode session `native` is a fork's child session, by the stored forks.
    pub fn fork_child(&self, native: &str) -> bool {
        self.store
            .read("", |tx| tx.fork_of_child(native))
            .ok()
            .flatten()
            .is_some()
    }

    pub fn fork_payer_rows(&self, fork: &ForkRecord, flight: Option<&Flight>, rows: &[Value]) {
        if let Err(error) = self
            .store
            .write(&fork.child, |tx| tx.payer_on_fork_rows(rows, flight))
        {
            tracing::warn!(target: "payer", child = %fork.child, %error,
                "a fork's stored answer could not be matched to its payer reports");
        }
    }
}

#[cfg(test)]
mod prefrontal_alias_tests {
    use super::*;

    #[test]
    fn prefrontal_fork_owner_and_refresh_follow_aliases_without_rewriting() {
        for (stored, caller) in [
            ("prefrontal-core", "prefrontal"),
            ("prefrontal", "prefrontal-core"),
        ] {
            let f = crate::runner::stand_in::fixture();
            let binding = crate::runner::stand_in::binding_as(caller);
            let reference = binding.session_ref().unwrap();
            let record: ForkRecord = serde_json::from_value(json!({
                "fork_id": "fork_alias", "session_ref": reference, "principal": stored,
                "head": "head", "child": "child", "prepared_at_ms": 1, "active_at_ms": 1
            }))
            .unwrap();
            f.runner
                .store
                .write(&reference, |tx| {
                    tx.put_fork(&record.fork_id, &record.child, &record)
                })
                .unwrap();
            assert_eq!(
                f.runner
                    .fork_of_caller(&binding, "fork_alias")
                    .unwrap()
                    .principal,
                stored
            );
            assert!(f
                .runner
                .fork_of_caller(&crate::runner::stand_in::binding_as("other"), "fork_alias")
                .is_err());
            f.runner
                .fork_refreshed(&binding, &json!({"fork_callers": [caller]}));
            assert_eq!(
                f.runner
                    .fork_of_caller(&binding, "fork_alias")
                    .unwrap()
                    .principal,
                stored
            );
            f.runner
                .fork_refreshed(&binding, &json!({"fork_callers": ["other"]}));
            assert!(f.runner.fork_of_caller(&binding, "fork_alias").is_err());
        }
    }
}
