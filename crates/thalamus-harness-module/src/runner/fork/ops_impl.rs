//! The fork operations themselves, and what the plugin's calls for a fork's child session
//! are answered with.
use super::*;

impl Runner {
    /// `session.fork_prepare {}`: name the fork's base, create the fork's child session
    /// and answer its id. The base is the head's newest model request, which only the
    /// plugin holds; it is named here by the newest message the head stores now, and
    /// taken when the fork asks its first question (`runner::fork`).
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
        let callers = self
            .store
            .read(&session_ref, |tx| tx.fork_callers())?
            .unwrap_or_default();
        if !callers.contains(&principal) {
            tracing::info!(target: "runner", session = %session_ref, caller = %principal,
                "fork prepare refused: the caller isn't among the plan's fork callers");
            return Err(not_admitted());
        }
        let host = self.fork_host().ok_or_else(unsupported)?;
        let forks = host.forks();
        let session = self
            .session(&session_ref)?
            .ok_or_else(|| base_unavailable("the session has sent no model request"))?;
        let head = session
            .host
            .as_ref()
            .map(|handle| handle.id.0.clone())
            .ok_or_else(|| base_unavailable("the session has sent no model request"))?;
        // A head that stores no message has sent no request a fork could be based on.
        let at = self
            .store
            .read(&session_ref, |tx| tx.newest_host_mid(&session.lineage))?
            .ok_or_else(|| base_unavailable("the session has sent no model request"))?;
        // The base is the newest request the head has sent by this moment. It is taken
        // before anything below waits, so a request the head sends meanwhile is not it.
        let based_at_ms = crate::now().0;
        // The model the head is on now is the one its newest request went to, or the one
        // its next request goes to.
        let Some(model) = host.session_model(&head).await else {
            return Err(Refusal::transient("the head's model couldn't be read"));
        };
        let provider = model["providerID"].as_str().unwrap_or_default();
        let model_id = model["id"].as_str().unwrap_or_default();
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        // The head's account is the one routing admitted last for the head. Admitted for
        // another route than the head's model, it isn't the account the base was sent on.
        let account = match relay.and_then(|relay| relay.latest_admission(&session_ref)) {
            Some((choice, admitted_provider, admitted_model))
                if admitted_provider == provider && admitted_model == model_id =>
            {
                Some(FrozenAccount {
                    account_id: choice.account_id,
                    credential_id: choice.credential_id,
                    provider: provider.to_owned(),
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
        let child = format!("ses_fork{id}");
        let now = forks.now_ms();
        let record = ForkRecord {
            fork_id: fork_id.clone(),
            session_ref: session_ref.clone(),
            principal,
            head,
            child: child.clone(),
            at,
            based_at_ms,
            model: model.clone(),
            base: FormerBase::default(),
            account,
            prepared_at_ms: now,
            active_at_ms: now,
            ended_at_ms: None,
            revoked: false,
            branch: Vec::new(),
            owner_principal,
            finished_at_ms: None,
            child_deleted: false,
        };
        // Astrocyte reads the shared server's store only for the sessions the billing
        // roots file declares, so the child is declared, through its fork's record, before
        // it exists: every model call it makes is billed. A child that couldn't be created
        // has its record and declaration dropped again; no question was ever posted to it,
        // so it holds no spend.
        let forget = || {
            let _ = self
                .store
                .write(&session_ref, |tx| tx.remove_fork(&fork_id));
            let _ = self.publish_billing(None);
        };
        self.store
            .write(&session_ref, |tx| tx.put_fork(&fork_id, &child, &record))?;
        if let Some(payer) = self.payer() {
            payer.observe_fork(&record);
        }
        if let Err(error) = self.publish_billing(None) {
            tracing::warn!(target: "runner", session = %session_ref, %error,
                "a fork's session couldn't be declared for billing; no fork is prepared");
            forget();
            return Err(Refusal::transient(
                "the fork's session couldn't be declared for billing",
            ));
        }
        if let Err(error) = host
            .create_fork_child(&session.launch.project_root, &record.head, &child, model)
            .await
        {
            tracing::warn!(target: "runner", session = %session_ref, %error,
                "a fork's session couldn't be created on the OpenCode 2 server");
            forget();
            return Err(Refusal::transient("the fork's session couldn't be created"));
        }
        tracing::info!(target: "runner", session = %session_ref, fork = %fork_id, %child,
            "a fork was prepared");
        Ok(serde_json::to_value(ForkPrepareReply::new(fork_id)).expect("a reply is JSON"))
    }

    /// The fork `fork_id` on the route's session, when `binding`'s caller prepared it and
    /// it isn't revoked. Any other fork is unknown to this caller.
    fn fork_of_caller(&self, binding: &Binding, fork_id: &str) -> Result<ForkRecord, Refusal> {
        let principal = principal(binding).ok_or_else(unknown_fork)?;
        let session_ref = binding.session_ref()?;
        self.store
            .read(&session_ref, |tx| tx.fork::<ForkRecord>(fork_id))?
            .filter(|fork| {
                fork.session_ref == session_ref && fork.principal == principal && !fork.revoked
            })
            .ok_or_else(unknown_fork)
    }

    /// `session.fork_ask {fork_id, ask_id, question}`, decided in the contract's order: the
    /// caller and revocation, a stored answer, a question in flight, expiry and end, then
    /// a new attempt, whose base and account are checked when its model request is asked
    /// for.
    pub(super) async fn fork_ask(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let request: ForkAskRequest = strict(params, &["fork_id", "ask_id", "question"])?;
        request.check().map_err(Refusal::invalid)?;
        let host = self.fork_host().ok_or_else(unknown_fork)?;
        let forks = host.forks();
        let fork = self.fork_of_caller(binding, &request.fork_id)?;
        self.fork_recover(host, &fork).await?;
        if let Some(payer) = self.payer() {
            payer.observe_fork(&fork);
        }
        let stored: Option<AskRecord> = self.store.read(&fork.session_ref, |tx| {
            tx.fork_ask(&fork.fork_id, &request.ask_id)
        })?;
        if let Some(answer) = stored.as_ref().and_then(|ask| ask.answer.as_ref()) {
            if stored
                .as_ref()
                .is_some_and(|ask| ask.question != request.question)
            {
                return Err(Refusal::new(
                    errors::ASK_ID_REUSE,
                    "this ask id was used for another question",
                    None,
                ));
            }
            return Ok(serde_json::to_value(answer).expect("an answer is JSON"));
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
        let now = forks.now_ms();
        if now >= fork.expires_at() {
            return Err(unknown_fork());
        }
        if fork.ended_at_ms.is_some() {
            return Err(Refusal::new(errors::FORK_ENDED, "the fork has ended", None));
        }
        let attempt = stored.as_ref().map_or(0, |ask| ask.attempts) + 1;
        let run_id = format!("fork_run_{}", uuid::Uuid::new_v4().simple());
        let question_mid = crate::opencode2::message_id();
        let in_flight = AskRecord {
            question: request.question.clone(),
            attempts: attempt,
            answer: None,
            run_id: None,
            flight: Some(FlightRecord {
                attempt,
                run_id: run_id.clone(),
                question_mid: question_mid.clone(),
                admission: None,
            }),
        };
        self.store.write(&fork.session_ref, |tx| {
            tx.put_fork_ask(&fork.fork_id, &request.ask_id, &in_flight)
        })?;
        let flight = self.fork_flight(&fork, &request.ask_id, attempt, &run_id, &question_mid);
        claim.fly(flight.clone());
        let outcome = self
            .fork_turn(host, &fork, &flight, &question_mid, &request.question)
            .await;
        if let Some(admitted) = flight.take_admission() {
            self.fork_release(&admitted.module, &admitted.admission_id, &run_id);
        }
        let decided = match outcome {
            // A refusal is never stored; only the attempt it took is counted.
            Err(refusal) => {
                let refused = AskRecord {
                    flight: None,
                    ..in_flight
                };
                self.store.write(&fork.session_ref, |tx| {
                    tx.put_fork_ask(&fork.fork_id, &request.ask_id, &refused)
                })?;
                tracing::info!(target: "runner", fork = %fork.fork_id, ask = %request.ask_id,
                    attempt, code = %refusal.code, "a fork's question was refused");
                return Err(refusal);
            }
            Ok(decided) => decided,
        };
        let revoked = self.fork_answered(
            host,
            &fork,
            &request.ask_id,
            &request.question,
            attempt,
            &run_id,
            &decided,
        )?;
        drop(claim);
        // The fork was revoked (its caller dropped from the head's plan) while its question
        // was in flight: the answer is stored, but this call is told the fork is gone.
        if revoked {
            return Err(unknown_fork());
        }
        Ok(serde_json::to_value(&decided.reply).expect("an answer is JSON"))
    }

    /// Store `decided` as the answer to attempt `attempt` (`run_id`) of ask `ask_id` of
    /// `fork`: the fork's branch takes the messages it keeps, its idle clock moves on, and
    /// an answer that ends the fork ends it. Answers whether the fork was revoked.
    #[allow(clippy::too_many_arguments)]
    fn fork_answered(
        &self,
        host: &crate::opencode2::Opencode2Host,
        fork: &ForkRecord,
        ask_id: &str,
        question: &str,
        attempt: u64,
        run_id: &str,
        decided: &Decided,
    ) -> Result<bool, Refusal> {
        let now = host.forks().now_ms();
        let answered = AskRecord {
            question: question.to_owned(),
            attempts: attempt,
            answer: Some(decided.reply.clone()),
            run_id: Some(run_id.to_owned()),
            flight: None,
        };
        let revoked = self.store.write(&fork.session_ref, |tx| {
            tx.put_fork_ask(&fork.fork_id, ask_id, &answered)?;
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
        tracing::info!(target: "runner", fork = %fork.fork_id, ask = %ask_id, attempt,
            run = %run_id, finish = %decided.reply.finish.as_str(),
            input_tokens = ?decided.reply.usage.input_tokens,
            cached_input_tokens = ?decided.reply.usage.cached_input_tokens,
            "a fork's question was answered");
        Ok(revoked)
    }

    /// Post the question in the fork's session and wait for its turn to end, answering
    /// what it came to, or the refusal of its model request.
    async fn fork_turn(
        &self,
        host: &crate::opencode2::Opencode2Host,
        fork: &ForkRecord,
        flight: &Flight,
        question_mid: &str,
        question: &str,
    ) -> Result<Decided, Refusal> {
        let client = host
            .fork_client()
            .await
            .map_err(|error| server_unavailable(fork, &error))?;
        let body = json!({
            "id": question_mid,
            "text": question,
            // The plugin passes a prompt marked as the runner's own straight on, without
            // the session's pre-user hooks: a fork's question is not the person's typing.
            "metadata": {crate::runner::store::entry_codec::opencode2::DELIVERY_KEY: {"fork_id": fork.fork_id}},
            "delivery": "queue",
        });
        if let Err(error) = client.prompt(&fork.child, body).await {
            tracing::warn!(target: "runner", fork = %fork.fork_id, %error,
                "a fork's question had no answer from the OpenCode 2 server");
        }
        self.fork_wait(&client, fork, flight, question_mid).await
    }

    /// Wait for the turn of the fork's question `question_mid`, already posted, to end,
    /// answering what it came to, or the refusal of its model request.
    async fn fork_wait(
        &self,
        client: &thalamus_harness_opencode::v2::Client,
        fork: &ForkRecord,
        flight: &Flight,
        question_mid: &str,
    ) -> Result<Decided, Refusal> {
        let started = tokio::time::Instant::now();
        let mut seen_active = false;
        loop {
            tokio::time::sleep(ASK_POLL).await;
            let elapsed = started.elapsed();
            if elapsed > ASK_LIMIT {
                tracing::warn!(target: "runner", fork = %fork.fork_id,
                    "a fork's question took too long; its turn is stopped");
                let _ = client.interrupt(&fork.child).await;
                let rows = fork_rows_after(client, &fork.child, question_mid)
                    .await
                    .unwrap_or_default();
                self.fork_payer_rows(fork, &rows);
                let mut decided = decide(question_mid, &[]);
                decided.reply.usage = decide(question_mid, &rows).reply.usage;
                return Ok(decided);
            }
            match client.active(&fork.child).await {
                Ok(true) => {
                    seen_active = true;
                    continue;
                }
                Ok(false) => {}
                Err(_) => continue,
            }
            let refused = flight.refusal();
            if let Some(refusal) = &refused {
                if REFUSALS.contains(&refusal.code.as_str()) {
                    self.fork_payer_rows(fork, &[]);
                    return Err(refusal.clone());
                }
                tracing::warn!(target: "runner", fork = %fork.fork_id, code = %refusal.code,
                    "the plugin couldn't make a fork's model request; the question fails");
            }
            let Ok(rows) = fork_rows_after(client, &fork.child, question_mid).await else {
                continue;
            };
            let settled = rows
                .iter()
                .rfind(|row| row["type"] == "assistant")
                .is_some_and(|row| {
                    row["time"]["completed"].is_number()
                        || row.get("error").is_some_and(|e| !e.is_null())
                });
            if settled || seen_active || refused.is_some() || elapsed > START_LIMIT {
                self.fork_payer_rows(fork, &rows);
                return Ok(decide(question_mid, &rows));
            }
        }
    }

    /// `session.fork_end {fork_id}`: end the fork. A question in flight finishes and its
    /// answer is stored.
    pub(super) async fn fork_end(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let request: fork_answer::ForkEndRequest = strict(params, &["fork_id"])?;
        let host = self.fork_host().ok_or_else(unknown_fork)?;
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

    /// Carry on an ask of `fork` that was in flight when the last module instance stopped.
    /// Its turn runs on the shared server, which its holder kept across the restart and
    /// this instance reaches through that holder like every other host call: the attempt
    /// is flown again in this process (so the plugin's model request for it, if it hasn't
    /// made one yet, is answered), its turn's end is awaited, and its answer is stored as a
    /// live ask's is. A turn that never started, or a server that ended, answers
    /// `model_error` from what was stored, as a live ask does. While the server can't be
    /// reached, the ask stays in flight and the call is refused as transient.
    async fn fork_recover(
        &self,
        host: &crate::opencode2::Opencode2Host,
        fork: &ForkRecord,
    ) -> Result<(), Refusal> {
        let forks = host.forks();
        if forks.busy(&fork.fork_id) {
            return Ok(());
        }
        let asks: Vec<(String, AskRecord)> = self
            .store
            .read(&fork.session_ref, |tx| tx.fork_asks(&fork.fork_id))?;
        for (ask_id, ask) in asks {
            let Some(record) = ask.flight.clone() else {
                continue;
            };
            // Another call carries this attempt on already.
            let Some(mut claim) = forks.claim(&fork.fork_id) else {
                return Ok(());
            };
            let client = host
                .fork_client()
                .await
                .map_err(|error| server_unavailable(fork, &error))?;
            let flight = self.fork_flight(
                fork,
                &ask_id,
                record.attempt,
                &record.run_id,
                &record.question_mid,
            );
            claim.fly(flight.clone());
            tracing::info!(target: "runner", fork = %fork.fork_id, ask = %ask_id,
                "a fork's question in flight at restart carries on");
            let outcome = self
                .fork_wait(&client, fork, &flight, &record.question_mid)
                .await;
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
                Ok(decided) => {
                    self.fork_answered(
                        host,
                        fork,
                        &ask_id,
                        &ask.question,
                        record.attempt,
                        &record.run_id,
                        &decided,
                    )?;
                }
                // As for a live ask: a refusal is never stored, only the attempt counted.
                Err(refusal) => {
                    let refused = AskRecord {
                        flight: None,
                        ..ask.clone()
                    };
                    self.store.write(&fork.session_ref, |tx| {
                        tx.put_fork_ask(&fork.fork_id, &ask_id, &refused)
                    })?;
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
    /// which declares its child session done to Astrocyte. The child is deleted only once
    /// Astrocyte's read watermark covers that ([`Runner::billing_permits_fork_delete`]),
    /// never on a timer of its own: its rows hold the fork's model calls, which are
    /// billed. The fork's records go once the child is gone and its answers have been
    /// kept an hour.
    pub(crate) async fn fork_retention(&self) {
        let Some(host) = self.fork_host() else {
            return;
        };
        let forks = host.forks();
        let Ok(records) = self.store.read("", |tx| tx.all_forks::<ForkRecord>()) else {
            return;
        };
        for mut fork in records {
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
                // finished by a later pass, once that question is answered.
                let in_flight = self
                    .store
                    .read(&fork.session_ref, |tx| {
                        tx.fork_asks::<AskRecord>(&fork.fork_id)
                    })
                    .is_ok_and(|asks| asks.iter().any(|(_, ask)| ask.flight.is_some()));
                if in_flight {
                    if let Some(runner) = self.self_ref.upgrade() {
                        let fork = fork.clone();
                        tokio::spawn(async move {
                            if let Some(host) = runner.fork_host() {
                                let _ = runner.fork_recover(host, &fork).await;
                            }
                        });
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
                    .store
                    .write(&fork.session_ref, |tx| {
                        tx.put_fork(&fork.fork_id, &fork.child, &fork)
                    })
                    .is_err()
                {
                    continue;
                }
            }
            if !fork.child_deleted {
                // After a failed delete the child waits out its backoff.
                let now = forks.now_ms();
                if !forks.delete_due(&fork.fork_id, now) {
                    continue;
                }
                if !matches!(
                    self.billing_permits_fork_delete(&fork.fork_id).await,
                    Ok(true)
                ) {
                    continue;
                }
                // A server that isn't running isn't started for this; the child waits.
                let Some(client) = host.running_client().await else {
                    continue;
                };
                match delete_child(forks, &client, &fork.child).await {
                    Ok(()) => {
                        if let Some(failures) = forks.delete_done(&fork.fork_id) {
                            tracing::info!(target: "runner", fork = %fork.fork_id, failures,
                                "a finished fork's session was deleted after failed attempts");
                        }
                    }
                    Err(reason) => {
                        // Logged once per reason: the pass runs every second, the backoff
                        // decides when the next attempt is.
                        if forks.delete_failed(&fork.fork_id, now, &reason) {
                            tracing::warn!(target: "runner", fork = %fork.fork_id,
                                child = %fork.child, %reason,
                                "a finished fork's session couldn't be deleted; it is tried \
                                 again, waiting twice as long each time, up to five minutes");
                        }
                        continue;
                    }
                }
                fork.child_deleted = true;
                if self
                    .store
                    .write(&fork.session_ref, |tx| {
                        tx.put_fork(&fork.fork_id, &fork.child, &fork)
                    })
                    .is_err()
                {
                    continue;
                }
                let _ = self.publish_billing(None);
                tracing::info!(target: "runner", fork = %fork.fork_id, child = %fork.child,
                    "a finished fork's session was deleted after Astrocyte read it");
            }
            let finished = fork.finished_at_ms.unwrap_or_default();
            if forks.now_ms().saturating_sub(finished) >= ANSWERS_KEPT_MS {
                let _ = self
                    .store
                    .write(&fork.session_ref, |tx| tx.remove_fork(&fork.fork_id));
            }
        }
    }

    /// Release a fork attempt's routing admission.
    fn fork_release(&self, module: &str, admission_id: &str, run_id: &str) {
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

    /// The flight of attempt `attempt` (`run_id`) of ask `ask_id` on `fork`, whose question
    /// is message `question_mid`: what the plugin is told to build the attempt's model
    /// request (`ForkStep` in opencode2-plugin/thalamus/wire.ts). The request's base is the
    /// plugin's own (`runner::fork`); the module names it, lists the fork's earlier
    /// questions and answers, and gives the head's output cap.
    fn fork_flight(
        &self,
        fork: &ForkRecord,
        ask_id: &str,
        attempt: u64,
        run_id: &str,
        question_mid: &str,
    ) -> Arc<Flight> {
        let session = self.session(&fork.session_ref).ok().flatten();
        let mut step = json!({
            "id": fork.fork_id,
            "head": fork.head,
            "at": fork.at,
            "based_at_ms": fork.based_at_ms,
            "branch": fork.branch,
            "question": question_mid,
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
        let surface = session
            .as_ref()
            .map(crate::runner::session_change::surface)
            .unwrap_or_default();
        let tools = json!({
            "managed": true,
            "system_text": surface["system_text"],
            "tools": surface["tools"],
        });
        Arc::new(Flight::new(
            fork.fork_id.clone(),
            ask_id.to_owned(),
            attempt,
            run_id.to_owned(),
            fork.session_ref.clone(),
            fork.child.clone(),
            step,
            fork.account.clone(),
            tools,
        ))
    }

    /// Answer the plugin's model-request step for a fork's child session: the fork's own
    /// routing admission for the head's account first, then the name of the fork's base. A second request in one ask is refused: it is OpenCode
    /// carrying on after a tool call, which a fork never runs.
    pub(crate) async fn fork_step(&self, flight: &Flight) -> Value {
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
        if let Err(refusal) = self.fork_admit(flight).await {
            let code = refusal.code.clone();
            flight.refuse(refusal);
            return json!({"managed": true, "refused": code});
        }
        let mut answer = flight.tools.clone();
        answer["fork"] = flight.step.clone();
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
    /// head's last request waits for its next one. Nothing of the head changes here: no
    /// messages are taken in, its provider is sent nothing, no view is applied, no send
    /// lands and no request is recorded. `model` is the model the fork's request goes to,
    /// which is the head's.
    ///
    /// Refused `fork_base_unavailable` when the head has stored a message since the fork
    /// was prepared: its stored messages then hold more than the base, and it will soon
    /// have sent a request the plugin keeps. The plugin asks only before a fork's first
    /// question, so this is not one of the fork's model requests.
    pub(crate) async fn fork_base(&self, flight: &Flight, model: Option<&str>) -> Value {
        match self.fork_base_surface(flight, model).await {
            Ok(surface) => surface,
            Err(refusal) => {
                tracing::info!(target: "runner", fork = %flight.fork_id, code = %refusal.code,
                    message = %refusal.message, "a fork's base could not be rebuilt from its head's stored messages");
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
        surface["managed"] = json!(true);
        match self.plan_in_force(head).await? {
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
    fn fork_base_stands(&self, flight: &Flight) -> bool {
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
    /// credential and standard tier, or the attempt is refused before any model call. A
    /// head whose account routing didn't choose has nothing to pin.
    async fn fork_admit(&self, flight: &Flight) -> Result<(), Refusal> {
        let Some(account) = &flight.account else {
            return Ok(());
        };
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let Some(relay) = relay else {
            return Ok(());
        };
        let conversation_key = keys::conversation_key(&flight.fork_id, &account.head_key);
        let admission_id = keys::admission_id(&flight.fork_id, &flight.ask_id, flight.attempt);
        let requested = crate::routing::Choice {
            account_id: account.account_id.clone(),
            credential_id: account.credential_id.clone(),
            method: None,
            provider: None,
        };
        let answer = relay
            .fork_account_for(crate::routing::ForkAccountRequest {
                provider: &account.provider,
                model: &account.model,
                conversation_key: &conversation_key,
                admission_id: &admission_id,
                requested: &requested,
            })
            .await;
        match answer {
            crate::routing::ForkAdmission::Admitted(admitted) => {
                // OpenCode 2 heads take only the standard tier, which routing names by
                // leaving its choice out.
                let mismatch = if admitted.account.account_id != account.account_id {
                    Some("account")
                } else if admitted.account.credential_id != account.credential_id {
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
                if let Some(mismatch) = mismatch {
                    tracing::warn!(target: "runner", fork = %flight.fork_id, %mismatch,
                        "routing admitted a fork on another account, credential or tier than its head's; the fork is held");
                    relay.fork_release(&admitted.module, &admitted.admission_id, &flight.run_id);
                    return Err(held(None, Some(mismatch)));
                }
                // Kept with the ask, so a restart releases it.
                let noted = (admitted.admission_id.clone(), admitted.module.clone());
                let written = self.store.write(&flight.session_ref, |tx| {
                    if let Some(mut ask) =
                        tx.fork_ask::<AskRecord>(&flight.fork_id, &flight.ask_id)?
                    {
                        if let Some(record) = ask.flight.as_mut() {
                            record.admission = Some(noted.clone());
                        }
                        tx.put_fork_ask(&flight.fork_id, &flight.ask_id, &ask)?;
                    }
                    Ok(())
                });
                if written.is_err() {
                    relay.fork_release(&admitted.module, &admitted.admission_id, &flight.run_id);
                    return Err(held(None, None));
                }
                flight.admit(admitted);
                Ok(())
            }
            crate::routing::ForkAdmission::Refused(code) if HELD_CODES.contains(&code.as_str()) => {
                tracing::warn!(target: "runner", fork = %flight.fork_id, routing_code = %code,
                    account = %account.account_id, "routing held the head's account from a fork");
                Err(held(Some(&code), None))
            }
            crate::routing::ForkAdmission::Refused(code) => {
                tracing::warn!(target: "runner", fork = %flight.fork_id, routing_code = %code,
                    account = %account.account_id, "routing refused the head's account to a fork");
                Err(blocked(&code))
            }
            crate::routing::ForkAdmission::Unavailable(reason) => {
                tracing::warn!(target: "runner", fork = %flight.fork_id, %reason,
                    "routing didn't answer a fork's account question; the fork is held");
                Err(held(None, None))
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

    /// An accepted refresh's `plan` names the fork callers from now on. A principal it
    /// drops loses every fork it prepared on the session, permanently: adding it back
    /// later revives none (llm-runner `fork_answer.revocation`).
    pub(in crate::runner) fn fork_refreshed(&self, binding: &Binding, plan: &Value) {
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
            tx.put_fork_callers(&callers)?;
            for mut fork in tx.session_forks::<ForkRecord>()? {
                if !fork.revoked && !callers.contains(&fork.principal) {
                    fork.revoked = true;
                    tx.put_fork(&fork.fork_id, &fork.child, &fork)?;
                }
            }
            Ok(())
        });
        if let Err(error) = written {
            tracing::warn!(target: "runner", session = %session_ref, %error,
                "a refresh's fork callers couldn't be recorded");
        }
    }

    /// Whether OpenCode session `native` is a fork's child session, by the stored forks.
    pub(crate) fn fork_child(&self, native: &str) -> bool {
        self.store
            .read("", |tx| tx.fork_of_child(native))
            .ok()
            .flatten()
            .is_some()
    }

    fn fork_payer_rows(&self, fork: &ForkRecord, rows: &[Value]) {
        if let Err(error) = self
            .store
            .write(&fork.child, |tx| tx.payer_on_fork_rows(rows))
        {
            tracing::warn!(target: "payer", child = %fork.child, %error,
                "a fork's stored answer could not be matched to its payer reports");
        }
    }
}

/// The refusal of a call on `fork` that needs the shared server while the host can't give
/// it one. The caller is told only that it may ask again, so the host's own reason
/// (`error`) is logged here.
fn server_unavailable(fork: &ForkRecord, error: &Value) -> Refusal {
    tracing::warn!(target: "runner", fork = %fork.fork_id, %error,
        "a fork's call couldn't reach the OpenCode 2 server");
    Refusal::transient("the OpenCode 2 server is unavailable")
}

/// Delete fork child session `child` from the server. A child the server no longer holds
/// (someone deleted it behind the runner's back) is gone already, which is all deleting
/// it was for: the client answers the server's 404 as a successful delete. The error is
/// the reason the delete failed.
async fn delete_child(
    _forks: &super::state::Forks,
    client: &thalamus_harness_opencode::v2::Client,
    child: &str,
) -> Result<(), String> {
    #[cfg(test)]
    if let Some(reason) = _forks.test_delete_attempt() {
        return Err(reason);
    }
    client
        .remove(child)
        .await
        .map_err(|error| error.to_string())
}

/// The rows the fork's child session `child` stored after its question `question_mid`,
/// oldest first.
async fn fork_rows_after(
    client: &thalamus_harness_opencode::v2::Client,
    child: &str,
    question_mid: &str,
) -> Result<Vec<Value>, thalamus_harness_opencode::http::ClientError> {
    let (mut rows, _) = client.messages(child, "desc", None, 50).await?;
    let at = rows.iter().position(|row| row["id"] == question_mid);
    rows.truncate(at.unwrap_or(rows.len()));
    rows.reverse();
    Ok(rows)
}
