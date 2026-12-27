use super::*;
use crate::runner::run_params::RoutedLimits;
use cortexkit_role_routing::account_continue::ContinueAnswer;
use rusqlite::{params, Connection};

pub(crate) enum Reasked {
    Denied(Box<cortexkit_role_budget::SpendLimitReached>, Vec<Value>),
    /// Asking again would bring the same answer, so the paused run ends with this error.
    Ended(Box<cortexkit_role_llm_runner::run::RunError>),
    Chosen(Box<ReaskedChoice>),
    Wait,
}

pub(crate) struct ReaskedChoice {
    admitted: Admitted,
    question: std::cell::Cell<Option<account_release::Question>>,
    continuation: Option<String>,
    pub(crate) hold: Option<PlacedHold>,
    pub(crate) limits: Option<RoutedLimits>,
}

impl ReaskedChoice {
    pub(crate) fn choice(&self) -> &Choice {
        &self.admitted.account
    }

    pub(crate) fn id(&self) -> &str {
        &self.admitted.id
    }

    pub(crate) fn is_held(&self, tx: &Connection) -> rusqlite::Result<bool> {
        tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_routing_admissions
             WHERE module=?1 AND admission_id=?2 AND run_id=?3)",
            params![self.admitted.module, self.id(), self.admitted.run],
            |row| row.get(0),
        )
    }

    pub(crate) fn store_start(&self, tx: &Connection, now: u64) -> rusqlite::Result<usize> {
        let session = self.admitted.session.as_deref().expect("run has a session");
        let (sequence, fields, change) = if let Some(sequence) = &self.continuation {
            (
                sequence.as_str(),
                json!({"run_id": self.admitted.run, "served_account_id": self.choice().account_id,
                    "credential_id": self.choice().credential_id}),
                admissions::Change::Continue(&self.admitted),
            )
        } else {
            (
                "handed",
                json!({"run_id": self.admitted.run}),
                admissions::Change::Start(session, &self.admitted),
            )
        };
        self.store_observation(tx, now, sequence, "admission_started", fields, change)
    }

    pub(crate) fn store_late_finish(
        &self,
        tx: &Connection,
        now: u64,
        pause_id: &str,
    ) -> rusqlite::Result<usize> {
        account_release::forget_admitted(
            tx,
            self.admitted.session.as_deref().expect("run has a session"),
            &self.admitted.run,
            self.id(),
        )?;
        self.store_observation(
            tx,
            now,
            pause_id,
            "run_finished",
            json!({"run_id": self.admitted.run}),
            admissions::Change::None,
        )
    }

    fn store_observation(
        &self,
        tx: &Connection,
        now: u64,
        sequence: &str,
        kind: &str,
        mut fields: Value,
        change: admissions::Change<'_>,
    ) -> rusqlite::Result<usize> {
        let id = self.id();
        let event_id = format!("{id}:{sequence}:{kind}");
        fields["kind"] = json!(kind);
        fields["admission_id"] = json!(id);
        fields["event_id"] = json!(event_id);
        let inserted = tx.execute(
            "INSERT OR IGNORE INTO harness_runner_routing_outbox
             (event_id,module,kind,params,stored_at_ms) VALUES (?1,?2,?3,?4,?5)",
            params![
                event_id,
                self.admitted.module,
                kind,
                fields.to_string(),
                now as i64
            ],
        )?;
        change.apply(tx, (inserted == 1).then(|| tx.last_insert_rowid()))?;
        Ok(inserted)
    }
}

impl Relay {
    pub(crate) fn warn_legacy_spend_denial(&self, session: &str) {
        if self
            .legacy_spend_warned
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(session.to_owned())
        {
            tracing::warn!(target: "routing", session_ref = session,
                "the plugin does not accept refusals; its request proceeds on its own login despite a spend denial");
        }
    }

    /// Keep a fork's routing terms fixed across retries, even if its parent
    /// session switches accounts or the router's capabilities change.
    pub(super) async fn ask_fork_route(
        &self,
        session: &str,
        module: &str,
        params: Value,
        deadline: tokio::time::Instant,
        until: Option<tokio::time::Instant>,
    ) -> Result<Result<Value, CallFailure>, tokio::time::error::Elapsed> {
        let ask = |at| {
            tokio::time::timeout_at(
                at,
                self.provider
                    .call(module, "route.account_for", params.clone()),
            )
        };
        let first = ask(deadline).await?;
        let unchecked = |answer: &Result<Value, CallFailure>| {
            matches!(answer,
            Err(CallFailure::Refused(body)) if body["code"] == crate::runner::spend_wait::UNAVAILABLE)
        };
        if unchecked(&first) {
            if let (Some(until), Some(runner)) =
                (until, self.runner.get().and_then(std::sync::Weak::upgrade))
            {
                if let Some(answer) = runner
                    .retry_spend_check(session, until, |at| async move {
                        let answer = ask(at).await.ok()?;
                        (matches!(&answer, Ok(_) | Err(CallFailure::Refused(_)))
                            && !unchecked(&answer))
                        .then_some(answer)
                    })
                    .await
                {
                    return Ok(answer);
                }
            }
        }
        Ok(first)
    }

    pub(crate) async fn reask_spend_routing(
        self: &Arc<Self>,
        session: &str,
        run: &str,
        scope: Option<&SessionScope>,
        (provider, model): (&str, &str),
        question: Value,
        now: impl Fn() -> u64,
    ) -> Option<Reasked> {
        let continuation = if question["mode"] == "continue" {
            Some(question["selection_id"].as_str()?.to_owned())
        } else {
            None
        };
        let id = question["admission_id"].as_str()?;
        let mut pending = None;
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        let answer = tokio::time::timeout_at(deadline, async {
            let module = self.provider.discover().await.ok()?;
            if continuation.is_none() {
                pending = account_release::Question::sent(
                    self,
                    (session, run),
                    id,
                    &module,
                    deadline,
                    false,
                );
            }
            let answer = call(
                self.provider.as_ref(),
                scope,
                &module,
                "route.account_for",
                question.clone(),
            )
            .await;
            if answer.is_ok()
                || matches!(&answer, Err(CallFailure::Refused(body)) if body["code"].is_string())
            {
                if let Some(question) = &mut pending {
                    question.mark_answered();
                }
            }
            Some((module, answer))
        })
        .await
        .ok()
        .flatten();
        self.routing_outage.observe("routing", matches!(&answer, Some((_, Ok(_))))
            || matches!(&answer, Some((_, Err(CallFailure::Refused(body)))) if body["code"].is_string()));
        let (module, answer) = answer?;
        let denied = |code: &str, detail: &Value| {
            if let Some(cause) = placement_changed(code, detail["reason"].as_str()) {
                let refused = AccountEvent::Refused {
                    code: code.to_owned(),
                    provider_code: run_error_code(code),
                    retry_after_secs: None,
                    limit_window: None,
                    cause: Some(cause),
                    origin_causes: crate::runner::causes::origin_causes(detail, &module),
                    withheld: true,
                };
                return Some(Reasked::Ended(Box::new(refused.run_error())));
            }
            (code == cortexkit_role_budget::SPEND_LIMIT_REACHED)
                .then(|| {
                    spend_limit_detail(detail, &module)
                        .map(|(limit, causes)| Reasked::Denied(Box::new(limit), causes))
                })
                .flatten()
        };
        let answer = match answer {
            Ok(answer) => answer,
            Err(CallFailure::Refused(body)) => {
                if self.spend_check_waits.load(Ordering::Relaxed)
                    && body["code"] == crate::runner::spend_wait::UNAVAILABLE
                {
                    if let Some(pending) = pending.take() {
                        pending.finish(true, false).await;
                    }
                    return Some(Reasked::Wait);
                }
                if let Some(pending) = pending.take() {
                    let unanswered = !body["code"].is_string();
                    let has_card = body["code"] == cortexkit_role_budget::SPEND_LIMIT_REACHED
                        && body["detail"]["card_id"].is_string();
                    pending.finish(unanswered || has_card, unanswered).await;
                }
                return denied(body["code"].as_str()?, &body["detail"]);
            }
            Err(_) => return None,
        };
        let (account, decision_id) = if continuation.is_some() {
            let mut continuation_answer = answer.clone();
            continuation_answer.as_object_mut()?.remove("paid_credits");
            match serde_json::from_value(continuation_answer).ok()? {
                ContinueAnswer::Hold(hold) => return denied(&hold.routing_code, &hold.detail),
                ContinueAnswer::Refuse(refused) => {
                    return denied(&refused.routing_code, &refused.detail)
                }
                ContinueAnswer::Offer(offer) => {
                    let exhausted = &question["exhausted"];
                    if offer.valid_until_ms <= now()
                        || offer.account.is_empty()
                        || offer.credential_id.is_empty()
                        || offer.decision_id.is_empty()
                        || exhausted["account"] == offer.account
                        || exhausted["credential_id"] == offer.credential_id
                    {
                        return None;
                    }
                    // A continuation doesn't carry the method or provider again.
                    let previous = self
                        .recorded_choice(session, run, provider, model)
                        .map(|(choice, _)| choice);
                    (
                        Choice {
                            account_id: offer.account,
                            credential_id: offer.credential_id,
                            paid_credits: answer["paid_credits"] == true,
                            method: previous.as_ref().and_then(|choice| choice.method.clone()),
                            provider: previous.and_then(|choice| choice.provider),
                        },
                        Some(offer.decision_id),
                    )
                }
                _ => return None,
            }
        } else {
            if answer["admission"]["state"] == "expired"
                || !matches_account_answer(&answer, id, question["decision_id"].as_str())
            {
                return None;
            }
            let account = &answer["account"];
            (
                Choice {
                    account_id: account["account_id"].as_str()?.to_owned(),
                    credential_id: account["credential_id"].as_str()?.to_owned(),
                    paid_credits: answer["paid_credits"] == true,
                    method: account["method"].as_str().map(str::to_owned),
                    provider: account["provider"].as_str().map(str::to_owned),
                },
                answer["reason"]["decision_id"].as_str().map(str::to_owned),
            )
        };
        let hold = PlacedHold::from_answer(&answer, id).ok()?;
        Some(Reasked::Chosen(Box::new(ReaskedChoice {
            question: std::cell::Cell::new(pending),
            admitted: Admitted {
                id: id.into(),
                chosen_at: crate::now().0,
                used: continuation.is_some(),
                model_retirement: Default::default(),
                side: false,
                gateway_attempt: None,
                head_turn: question["head_turn"] == true,
                account,
                decision_id,
                run: run.into(),
                session: Some(session.into()),
                provider: provider.into(),
                model: model.into(),
                module,
                origin: (provider == "anthropic").then(|| "upstream".into()),
            },
            continuation,
            hold,
            limits: RoutedLimits::from_answer(&answer),
        })))
    }

    /// Keep a normal finish from overtaking a resumed admission between its commit and
    /// publication in the relay's in-memory index.
    pub(crate) fn commit_reasked_choice(
        &self,
        session: &str,
        run: &str,
        choice: &ReaskedChoice,
        commit: impl FnOnce() -> Result<(bool, usize), crate::Error>,
    ) -> Result<bool, crate::Error> {
        let _order = self.order();
        self.store_starts();
        let installed = self.outbox.commit_external(commit)?;
        if let Some(question) = choice.question.take() {
            question.admitted();
        }
        if installed {
            let admitted = &choice.admitted;
            let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
            let record = admissions
                .entry((session.to_owned(), run.to_owned()))
                .or_default();
            record.held.retain(|held| held.id != admitted.id);
            record.held.push(admitted.clone());
            record.exhausted = None;
            self.latest
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(session.into(), admitted.clone());
            self.limited
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&admitted.id);
        }
        Ok(installed)
    }
}
