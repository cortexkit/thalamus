use super::*;
use crate::runner::run_params::RoutedLimits;
use cortexkit_role_routing::account_continue::ContinueAnswer;
use rusqlite::{params, Connection};

pub(super) async fn call_account(
    provider: &dyn Provider,
    scope: Option<&SessionScope>,
    module: &str,
    params: Value,
    can_wait: bool,
) -> Result<Value, CallFailure> {
    // A repeat may reach a different version of Routing. Never strip the card
    // policy from the saved question or send it to a router that cannot read it.
    let billing = params["exhausted"]["limit_window"] == "billing_exhausted";
    if params["mode"] == "continue" && (params["card"] == "never" || billing) {
        let names = provider
            .card_capabilities(module)
            .await
            .ok_or(CallFailure::Unreachable)?;
        if (params["card"] == "never" && !continuation::takes_card(&names))
            || (billing && !prepaid::supported(&names))
        {
            return Err(CallFailure::Unreachable);
        }
    }
    if let Some((scope, epochs)) = scope.zip(provider.scope_epochs()) {
        epochs
            .open(
                Some(scope),
                |failure| *failure == CallFailure::ScopeEnded,
                |live| {
                    let params = params.clone();
                    async move {
                        provider
                            .call_account(live.as_ref().or(Some(scope)), module, params, can_wait)
                            .await
                    }
                },
            )
            .await
    } else {
        provider.call_account(scope, module, params, can_wait).await
    }
}

pub(super) async fn retry_unsettled_account(
    provider: &dyn Provider,
    scope: Option<&SessionScope>,
    module: &str,
    params: Value,
    first: &Value,
    until: tokio::time::Instant,
) -> Result<Value, CallFailure> {
    use crate::runner::spend_wait;
    let wait = spend_wait::Unsettled::routing(first);
    let until = spend_wait::unsettled_until(until);
    if let Some(question) = wait.repeat(params) {
        let mut retry = wait.retry_ms();
        while let Some(at) = spend_wait::after_unsettled(until, retry).await {
            let reply = tokio::time::timeout_at(
                at,
                call_account(provider, scope, module, question.clone(), true),
            )
            .await;
            match reply {
                Ok(Err(CallFailure::Refused(body))) if spend_wait::invalid_choice(&body) => break,
                Ok(Err(CallFailure::Refused(body))) if body["code"] == spend_wait::UNSETTLED => {
                    let wait = spend_wait::Unsettled::routing(&body["detail"]);
                    if wait.choice().is_none() {
                        break;
                    }
                    retry = wait.retry_ms();
                }
                Ok(Err(CallFailure::Refused(body))) if body["code"] == spend_wait::UNAVAILABLE => {}
                Ok(answer @ (Ok(_) | Err(CallFailure::Refused(_))))
                    if tokio::time::Instant::now() < until =>
                {
                    return answer
                }
                _ => {}
            }
        }
    }
    Err(CallFailure::Refused(json!({"code": spend_wait::UNSETTLED})))
}

impl Relay {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn select_with_fence_until(
        self: &Arc<Self>,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        warm_credential: Option<&str>,
        candidates: Option<&Value>,
        decision_id: Option<&str>,
        admission_id: Option<String>,
        head_scope: bool,
        scope: Option<&SessionScope>,
        fence: Option<SelectionFence>,
        requested_tier: cortexkit_role_llm_runner::service_tier::ServiceTier,
        refuses_limit: bool,
        extras: Option<Extras>,
        deadline: tokio::time::Instant,
        now: impl Fn() -> u64,
    ) -> Selection {
        Box::pin(self.select_recorded_until(
            session,
            run,
            provider,
            model,
            hold_wait_max_s,
            warm_credential,
            candidates,
            decision_id,
            admission_id,
            head_scope,
            scope,
            fence,
            requested_tier,
            refuses_limit,
            extras,
            None,
            fence.is_some_and(|fence| fence.can_wait),
            deadline,
            now,
        ))
        .await
    }
}

pub(crate) enum Reasked {
    Denied(Box<cortexkit_role_budget::SpendLimitReached>, Vec<Value>),
    /// Asking again would bring the same answer, so the paused run ends with this error.
    Ended(Box<cortexkit_role_llm_runner::run::RunError>),
    Chosen(Box<ReaskedChoice>),
    Wait,
    NotReady(u64),
    Unsettled(crate::runner::spend_wait::Unsettled),
}

pub(crate) struct ReaskedChoice {
    pub(super) admitted: Admitted,
    pub(super) question: std::cell::Cell<Option<account_release::Question>>,
    pub(super) continuation: Option<String>,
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
        use crate::runner::spend_wait;
        let ask = |at, question: Value| {
            tokio::time::timeout_at(
                at,
                call_account(self.provider.as_ref(), None, module, question, true),
            )
        };
        let mut first = ask(deadline, params.clone()).await?;
        let unchecked = |answer: &Result<Value, CallFailure>| {
            matches!(answer,
            Err(CallFailure::Refused(body)) if body["code"] == crate::runner::spend_wait::UNAVAILABLE)
        };
        if unchecked(&first) {
            if let (Some(until), Some(runner)) =
                (until, self.runner.get().and_then(std::sync::Weak::upgrade))
            {
                if let Some(answer) = runner
                    .retry_spend_check(session, until, |at| {
                        let question = params.clone();
                        async move {
                            let answer = ask(at, question).await.ok()?;
                            (matches!(&answer, Ok(_) | Err(CallFailure::Refused(_)))
                                && !unchecked(&answer))
                            .then_some(answer)
                        }
                    })
                    .await
                {
                    first = answer;
                }
            }
        }
        if let (Some(until), Err(CallFailure::Refused(body))) = (until, &first) {
            if self.takes_spending_unsettled() && body["code"] == spend_wait::UNSETTLED {
                return Ok(retry_unsettled_account(
                    self.provider.as_ref(),
                    None,
                    module,
                    params,
                    &body["detail"],
                    until,
                )
                .await);
            }
        }
        Ok(first)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn reask_spend_routing(
        self: &Arc<Self>,
        session: &str,
        run: &str,
        scope: Option<&SessionScope>,
        (provider, model): (&str, &str),
        question: Value,
        unsettled: Option<&crate::runner::spend_wait::Unsettled>,
        now: impl Fn() -> u64,
    ) -> Option<Reasked> {
        use crate::runner::spend_wait;
        let repeated = match unsettled {
            Some(wait) => match wait.repeat(question.clone()) {
                Some(repeated) => repeated,
                None => return Some(Reasked::Ended(Box::new(spend_wait::error(true)))),
            },
            None => question.clone(),
        };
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
            let billing = repeated["exhausted"]["limit_window"] == "billing_exhausted";
            if continuation.is_some() && (repeated["card"] == "never" || billing) {
                let names = self.provider.card_capabilities(&module).await?;
                if (repeated["card"] == "never" && !continuation::takes_card(&names))
                    || (billing && !prepaid::supported(&names))
                {
                    // The run was waiting for spending to be checked, but the
                    // replacement router cannot continue it without a card.
                    // Its saved question still names the account's own limit.
                    return Some(Err(original_limit(&question)));
                }
            }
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
            let answer = call_account(self.provider.as_ref(), scope, &module, repeated, true).await;
            if answer.is_ok()
                || matches!(&answer, Err(CallFailure::Refused(body)) if body["code"].is_string())
            {
                if let Some(question) = &mut pending {
                    question.mark_answered();
                }
            }
            Some(Ok((module, answer)))
        })
        .await
        .ok()
        .flatten();
        let answer = match answer.transpose() {
            Err(error) => return Some(Reasked::Ended(error)),
            Ok(answer) => answer,
        };
        self.routing_outage.observe("routing", matches!(&answer, Some((_, Ok(_))))
            || matches!(&answer, Some((_, Err(CallFailure::Refused(body)))) if body["code"].is_string()));
        let (module, answer) = answer?;
        let denied = |code: &str, detail: &Value| {
            if code == NOT_READY {
                return not_ready_delay(detail).map(Reasked::NotReady);
            }
            if let Some(cause) = placement_changed(code, detail["reason"].as_str()) {
                let refused = AccountEvent::Refused {
                    pool_reset: None,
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
                let new = (body["code"] == spend_wait::UNSETTLED
                    && (unsettled.is_some() || self.takes_spending_unsettled()))
                .then(|| spend_wait::Unsettled::routing(&body["detail"]));
                if new.is_some() || (unsettled.is_some() && spend_wait::invalid_choice(&body)) {
                    if let Some(pending) = pending.take() {
                        pending.finish(true, false).await;
                    }
                    return Some(match new.filter(|wait| wait.choice().is_some()) {
                        Some(wait) => Reasked::Unsettled(wait),
                        None => Reasked::Ended(Box::new(spend_wait::error(true))),
                    });
                }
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
        // The person approved the price of the request as it was when the question was asked.
        let asked = crate::runner::request_size::RequestSize::tokens_named_in(&question);
        let hold = PlacedHold::from_answer(&answer, id, asked).ok()?;
        Some(Reasked::Chosen(Box::new(ReaskedChoice {
            question: std::cell::Cell::new(pending),
            admitted: Admitted {
                awaiting_model_request: false,
                id: id.into(),
                chosen_at: crate::now().0,
                used: continuation.is_some(),
                model_retirement: Default::default(),
                side: false,
                gateway_attempt: None,
                head_turn: question["head_turn"] == true,
                account,
                decision_id,
                decision_lease_until_ms: question["decision_id"]
                    .as_str()
                    .and_then(|_| answer["pin"]["lease_valid_until_ms"].as_u64()),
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
        retired: Option<&str>,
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
            if let Some(retired) = retired {
                record.held.retain(|held| held.id != retired);
                for id in record
                    .reusable
                    .values_mut()
                    .filter(|id| id.as_str() == retired)
                {
                    id.clone_from(&admitted.id);
                }
                self.limited
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(retired);
            }
            record.held.push(admitted.clone());
            record.exhausted = None;
            record.prepaid = None;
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

fn original_limit(question: &Value) -> Box<cortexkit_role_llm_runner::run::RunError> {
    let evidence = &question["exhausted"];
    if evidence["limit_window"] == "billing_exhausted" {
        return Box::new(prepaid::empty_balance());
    }
    let limit_window = ["five_hour", "seven_day", "credit"]
        .into_iter()
        .find(|window| evidence["limit_window"] == *window);
    Box::new(
        AccountEvent::Limit {
            limit_window,
            resets_at_ms: evidence["resets_at_ms"].as_u64(),
            status: None,
            pool_reset: None,
        }
        .run_error(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_router_downgrade_ends_the_saved_no_card_wait_with_the_providers_limit() {
        let provider = crate::routing::tests::Fake::new();
        let relay = Relay::new(provider.clone());
        *provider.capabilities.lock().unwrap() =
            Some(["account_continue".into(), "account_for_card".into()].into());
        let question = json!({"mode":"continue", "admission_id":"original", "selection_id":"once", "card":"never",
            "exhausted":{"account":"a", "credential_id":"key-a", "limit_window":"seven_day", "resets_at_ms":99000}});
        let answer = relay
            .reask_spend_routing(
                "session",
                "run",
                None,
                ("anthropic", "opus"),
                question,
                None,
                || 1,
            )
            .await;
        let Some(Reasked::Ended(error)) = answer else {
            panic!("the saved wait must end")
        };
        assert!(provider.account_requests().is_empty());
        let error = json!(error);
        assert_eq!(error["provider_code"], "account_limit_exhausted");
        assert_eq!(error["limit_window"], "seven_day", "{error}");
        assert_eq!(error["resets_at_ms"], 99000);
    }

    #[tokio::test]
    async fn a_saved_no_card_continuation_cannot_be_sent_after_a_downgrade() {
        let provider = crate::routing::tests::Fake::new();
        let question = json!({"mode":"continue", "admission_id":"original", "selection_id":"once", "card":"never"});
        for names in [
            None,
            Some(["account_continue".into(), "account_for_card".into()].into()),
            Some(["account_continue".into(), "account_continue_billing".into()].into()),
        ] {
            *provider.capabilities.lock().unwrap() = names;
            assert_eq!(
                call_account(provider.as_ref(), None, "router", question.clone(), true).await,
                Err(CallFailure::Unreachable)
            );
        }
        assert!(provider.account_requests().is_empty());
        *provider.capabilities.lock().unwrap() = Some(
            [
                "account_continue".into(),
                "account_for_card".into(),
                "account_continue_billing".into(),
            ]
            .into(),
        );
        call_account(provider.as_ref(), None, "router", question.clone(), true)
            .await
            .unwrap();
        assert_eq!(provider.account_requests(), vec![question]);
    }

    #[tokio::test(start_paused = true)]
    async fn spending_unsettled_continuation_repeats_its_selection_id_and_first_choice() {
        use crate::runner::spend_wait::{Unsettled, UNSETTLED};
        let provider = crate::routing::tests::Fake::new();
        let relay = Relay::new(provider.clone());
        relay.set_spend_check_waits(true);
        relay.set_spending_unsettled(true);
        let first = Unsettled::routing(&json!({"choice":"first-pin","retry_after_ms":250}));
        let original = json!({"mode":"continue", "admission_id":"admission",
            "selection_id":"selection", "exhausted":{"account":"a", "credential_id":"c"}});
        *provider.answer.lock().unwrap() = Err(json!({"code":UNSETTLED,
            "detail":{"choice":"different-pin","retry_after_ms":250}}));
        for _ in 0..2 {
            let result = relay
                .reask_spend_routing(
                    "session",
                    "run",
                    None,
                    ("anthropic", "opus"),
                    original.clone(),
                    Some(&first),
                    || 0,
                )
                .await;
            assert!(matches!(result, Some(Reasked::Unsettled(_))));
        }
        let mut repeated = original;
        repeated["choice"] = json!("first-pin");
        assert_eq!(
            provider.account_requests(),
            vec![repeated.clone(), repeated]
        );
    }
}
