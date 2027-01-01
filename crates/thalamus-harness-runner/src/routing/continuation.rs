use super::*;
pub(super) use cortexkit_role_routing::account_continue::ExhaustedAccount;
use cortexkit_role_routing::{
    account_continue::{ContinueAnswer, ContinueOffer, ContinueRequest},
    capabilities::{ACCOUNT_CONTINUE, ACCOUNT_CONTINUE_BILLING, ACCOUNT_HEAD_TURN},
};
use tokio::time::Instant;

pub(super) fn takes_card(names: &BTreeSet<String>) -> bool {
    names.contains(ACCOUNT_CONTINUE)
        && names.contains(crate::runner::spend_limit::ACCOUNT_FOR_CARD)
        && names.contains(ACCOUNT_CONTINUE_BILLING)
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Continuation<'a> {
    pub after: Option<&'a str>,
    pub exhausted: Option<&'a Value>,
    pub billing_request: Option<&'a str>,
}

impl Relay {
    /// Ask about the account named by the matched quota report. Without evidence
    /// for the latest choice or router support, ask without `mode` or `selection_id`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn continue_account(
        self: &Arc<Self>,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        candidates: Option<&Value>,
        head_scope: bool,
        scope: Option<&SessionScope>,
        fence: Option<SelectionFence>,
        continuation: Continuation<'_>,
        refuses_limit: bool,
        deadline: Instant,
        now: impl Fn() -> u64,
    ) -> Option<Selection> {
        let billing = if continuation.after.is_none() && continuation.billing_request.is_some() {
            // After a timed wait the program starts the step again. It no longer holds
            // the refusal, so only the admission's saved evidence can authorize it.
            Some(self.resume_empty_key(session, run, continuation.billing_request?)?)
        } else if let Some(next) = continuation.billing_request {
            let after = continuation.after?.to_owned();
            let mut proof = continuation.exhausted?.clone();
            proof["model"] = json!(model);
            proof["provider"] = json!(provider);
            let (relay, session, run, next, at) = (
                self.clone(),
                session.to_owned(),
                run.to_owned(),
                next.to_owned(),
                now(),
            );
            Some(
                tokio::task::spawn_blocking(move || {
                    relay.record_empty_key(&session, &run, &after, &next, &proof, at)
                })
                .await
                .ok()??,
            )
        } else {
            None
        };
        if let (None, Some(after), Some(proof)) =
            (&billing, continuation.after, continuation.exhausted)
        {
            if self
                .take_continuation_proof(session, run, after, proof, deadline)
                .await
                .is_err()
            {
                return Some(Selection::of(Admission::Unavailable("timeout")));
            }
        }
        if fence.is_some_and(|fence| fence.side && fence.held) {
            // A side request can report a real limit but cannot switch the run's account.
            return None;
        }
        let (previous, exhausted) =
            self.exhausted_account(session, run, provider, model, continuation.after)?;
        if (exhausted.limit_window == cortexkit_role_routing::account_continue::BILLING_EXHAUSTED)
            != billing.is_some()
        {
            return None;
        }
        // Returning None asks for a fresh admission. That is not a substitute
        // for continuing a paid request under its original spending policy.
        let decline = || {
            Some(crate::runner::routing::stopped(
                crate::runner::spend_check::Stop::RunEnded,
            ))
        };
        let Ok(Ok((module, mut capabilities))) =
            tokio::time::timeout_at(deadline, self.provider.target()).await
        else {
            return if refuses_limit { decline() } else { None };
        };
        if module != previous.module {
            return if refuses_limit { decline() } else { None };
        }
        if refuses_limit || billing.is_some() {
            let bound = deadline.min(Instant::now() + WARM_HINT_WAIT);
            capabilities = tokio::time::timeout_at(bound, self.provider.card_capabilities(&module))
                .await
                .ok()
                .flatten();
            if capabilities.is_none() {
                return decline();
            }
        } else if capabilities.is_none() {
            let bound = deadline.min(Instant::now() + WARM_HINT_WAIT);
            capabilities = tokio::time::timeout_at(bound, self.provider.wait_capabilities(&module))
                .await
                .ok()
                .flatten();
        }
        let capabilities = capabilities.filter(|caps| caps.contains(ACCOUNT_CONTINUE))?;
        if billing.is_some() && !super::prepaid::supported(&capabilities) {
            return None;
        }
        let no_card = refuses_limit && takes_card(&capabilities);
        if refuses_limit && !no_card && previous.account.paid_by_use() {
            return decline();
        }
        let Some(previous_decision) = previous.decision_id.as_deref().filter(|id| !id.is_empty())
        else {
            return if refuses_limit { decline() } else { None };
        };
        // The selection id is new for every question, also when a plugin repeats its own
        // word for word: routing answers an id it has seen with its first answer again,
        // and a wait would then never end.
        let mut question = ContinueRequest::new(
            run,
            &previous.id,
            session,
            previous_decision,
            exhausted,
            billing
                .as_ref()
                .map(|stop| stop.selection_id.clone())
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
        );
        question.head_turn = head_scope && capabilities.contains(ACCOUNT_HEAD_TURN);
        if no_card {
            question.card = Some(cortexkit_role_routing::account::AccountCard::Never);
        }

        self.wait_for_prior_observations(session, run, deadline)
            .await;
        let counters = &self.counters.account_for;
        counters.total.fetch_add(1, Ordering::Relaxed);
        let params = serde_json::to_value(&question).expect("a continuation question serializes");
        let account_id = previous.account.account_id.clone();
        let denied = |code: String, detail: &Value| {
            let model_failure_causes = fence
                .filter(|fence| fence.model_trial)
                .map(|_| model_change_refusal_causes(&code, detail, provider, model, &module));
            let mut selection = refusal(code, detail, now());
            selection.refusal_causes = crate::runner::causes::origin_causes(detail, &module);
            selection.model_failure_causes = model_failure_causes;
            if selection.refused.as_deref() == Some(cortexkit_role_budget::SPEND_LIMIT_REACHED) {
                selection.spend_denial = RoutingSpendDenial::from_refusal(
                    detail,
                    params.clone(),
                    Some(account_id.clone()),
                    &module,
                );
            }
            selection
        };
        let answer = tokio::time::timeout_at(
            deadline,
            call_account(
                self.provider.as_ref(),
                scope,
                &module,
                params.clone(),
                fence.is_some_and(|fence| fence.can_wait),
            ),
        )
        .await;
        let spent_side = self.takes_spending_unsettled()
            && fence.is_some_and(|fence| fence.side && fence.can_wait);
        let answer = match answer {
            Ok(Err(CallFailure::Refused(body)))
                if spent_side && body["code"] == crate::runner::spend_wait::UNSETTLED =>
            {
                Ok(super::spend_reask::retry_unsettled_account(
                    self.provider.as_ref(),
                    scope,
                    &module,
                    params.clone(),
                    &body["detail"],
                    deadline,
                )
                .await)
            }
            answer => answer,
        };
        self.routing_outage.observe(
            "routing",
            matches!(&answer, Ok(Ok(_)))
                || matches!(&answer, Ok(Err(CallFailure::Refused(body))) if body["code"].is_string()),
        );
        let selection = match answer {
            Ok(Ok(mut answer)) => {
                let Ok(budget_hold) =
                    PlacedHold::from_answer(&answer, hold_placement_id(&question), None)
                else {
                    counters.malformed.fetch_add(1, Ordering::Relaxed);
                    return Some(Selection::of(Admission::Unavailable("malformed")));
                };
                let paid_credits = answer["paid_credits"] == true;
                if let Some(fields) = answer.as_object_mut() {
                    fields.remove("paid_credits");
                }
                match serde_json::from_value(answer) {
                    Ok(ContinueAnswer::Offer(offer)) => {
                        let run_id = question.run_id.clone();
                        let selection = self
                            .take_offer(
                                session,
                                question,
                                previous,
                                offer,
                                paid_credits,
                                candidates,
                                now(),
                                scope,
                                budget_hold.clone(),
                                fence,
                                continuation.after,
                            )
                            .await;
                        // Even a losing offer may have reserved a hold. The runner compares it
                        // with the run's current hold before queuing any release.
                        if let Some(hold) = budget_hold
                            .as_ref()
                            .filter(|_| !matches!(selection.admission, Admission::Chosen(_)))
                        {
                            let _ = self.commit_selection(
                                session,
                                &run_id,
                                scope,
                                Some(hold),
                                None,
                                None,
                                None,
                                || {},
                            );
                        }
                        selection
                    }
                    Ok(ContinueAnswer::Hold(hold)) => {
                        if billing.is_some()
                            && hold.routing_code != cortexkit_role_budget::SPEND_LIMIT_REACHED
                        {
                            return Some(match hold.until_ms {
                                Some(until) => {
                                    let mut selection = denied(hold.routing_code, &hold.detail);
                                    selection.billing_hold_until = Some(until);
                                    selection.resets_at_ms = Some(until);
                                    selection.capacity = None;
                                    selection
                                }
                                None => super::prepaid::ended(),
                            });
                        }
                        let saved_reset = waits_for_saved_reset(&hold.detail);
                        let mut selection = denied(hold.routing_code, &hold.detail);
                        // A continuation hold carries its snapshot beside `until_ms`, not in detail.
                        selection.pool_reset = hold
                            .pool_reset
                            .and_then(|reset| serde_json::from_value(json!(reset)).ok());
                        // The auth plugins read a hold as another thing, a wait on the
                        // account they are on. A saved reset is told as the capacity wait
                        // that a first question gets for it.
                        if saved_reset {
                            selection.capacity = Some(CapacityRefusal::until(hold.until_ms, now()));
                            selection.saved_reset = true;
                        }
                        if let Some(until) = hold.until_ms {
                            selection.retry_after_secs =
                                Some(until.saturating_sub(now()).div_ceil(1000) as f64);
                        }
                        selection
                    }
                    Ok(ContinueAnswer::Refuse(_)) if billing.is_some() => super::prepaid::ended(),
                    Ok(ContinueAnswer::Refuse(refused)) => {
                        denied(refused.routing_code, &refused.detail)
                    }
                    _ => Selection::of(Admission::Unavailable("malformed")),
                }
            }
            Ok(Err(CallFailure::Refused(body))) if body["code"].is_string() => {
                let mut selection = denied(
                    body["code"].as_str().unwrap_or_default().into(),
                    &body["detail"],
                );
                if self.spend_check_waits.load(Ordering::Relaxed)
                    && !(spent_side && body["code"] == crate::runner::spend_wait::UNSETTLED)
                {
                    selection.spend_unchecked =
                        crate::runner::spend_wait::RoutingWait::from_refusal(
                            params.clone(),
                            &body,
                            fence.is_some_and(|fence| fence.can_wait)
                                && self.takes_spending_unsettled(),
                        );
                }
                selection
            }
            Ok(Err(_)) => Selection::of(Admission::Unavailable("unreachable")),
            Err(_) => Selection::of(Admission::Unavailable("timeout")),
        };
        match selection.admission {
            Admission::Chosen(_) => &counters.chosen,
            Admission::Refused(_) => &counters.refused,
            Admission::Unavailable("malformed") => &counters.malformed,
            Admission::Unavailable("timeout") => &counters.timeout,
            _ => &counters.unavailable,
        }
        .fetch_add(1, Ordering::Relaxed);
        Some(selection)
    }

    async fn take_continuation_proof(
        self: &Arc<Self>,
        session: &str,
        run: &str,
        after: &str,
        proof: &Value,
        deadline: Instant,
    ) -> Result<(), ()> {
        let known = self
            .request_reports
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .question(session, after)
            .is_some_and(|question| question.admission.run == run);
        if !known {
            return Ok(());
        }
        let Some(report) = proof_report(after, proof) else {
            return Ok(());
        };
        let relay = self.clone();
        let (session, run) = (session.to_owned(), run.to_owned());
        // The proof uses the same ordered outbox as a separate report. Do not
        // issue the question before the proof has been taken into that outbox.
        tokio::time::timeout_at(
            deadline,
            tokio::task::spawn_blocking(move || {
                let seq = format!("proof-{}", uuid::Uuid::new_v4());
                relay.report_inner(&session, &seq, &report, false, Some(&run));
            }),
        )
        .await
        .map_err(|_| ())?
        .map_err(|_| ())
    }

    fn exhausted_account(
        &self,
        session: &str,
        run: &str,
        provider: &str,
        model: &str,
        after: Option<&str>,
    ) -> Option<(Admitted, ExhaustedAccount)> {
        let admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let record = admissions.get(&(session.into(), run.into()))?;
        let (id, exhausted, asked_choice) = if let Some(after) = after {
            let reports = self
                .request_reports
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let question = reports
                .question(session, after)
                .filter(|q| q.admission.run == run)?;
            (
                question.admission.id.clone(),
                question.exhausted.clone()?,
                Some(question.admission.account.clone()),
            )
        } else {
            let (id, exhausted) = record.exhausted.as_ref()?;
            (id.clone(), exhausted.clone(), None)
        };
        let latest = self.latest.lock().unwrap_or_else(|p| p.into_inner());
        let latest = latest.get(session)?;
        if latest.run != run
            || latest.id != id
            || asked_choice
                .as_ref()
                .is_some_and(|choice| latest.account != *choice)
        {
            return None;
        }
        let previous = record.held.iter().find(|a| {
            a.id == id
                && a.provider == provider
                && a.model == model
                && a.account.account_id == exhausted.account
                && a.account.credential_id == exhausted.credential_id
        })?;
        Some((previous.clone(), exhausted))
    }

    #[allow(clippy::too_many_arguments)]
    async fn take_offer(
        self: &Arc<Self>,
        session: &str,
        question: ContinueRequest,
        previous: Admitted,
        offer: ContinueOffer,
        paid_credits: bool,
        candidates: Option<&Value>,
        now_ms: u64,
        scope: Option<&SessionScope>,
        budget_hold: Option<PlacedHold>,
        fence: Option<SelectionFence>,
        after: Option<&str>,
    ) -> Selection {
        // Routing leaves out the login that reached its limit until a later reading shows the
        // limit set back. It then offers the run's own account again, with one account the
        // only offer there is.
        let same_account = offer.account == question.exhausted.account;
        let same_credential = offer.credential_id == question.exhausted.credential_id;
        let valid_for = offer.valid_until_ms.saturating_sub(now_ms);
        if valid_for == 0 {
            return Selection::of(Admission::Unavailable("expired"));
        }
        if offer.account.is_empty()
            || offer.credential_id.is_empty()
            || offer.decision_id.is_empty()
            || same_account != same_credential
            || (same_account
                && question.exhausted.limit_window
                    == cortexkit_role_routing::account_continue::BILLING_EXHAUSTED)
            || candidates
                .filter(|view| !view.is_null())
                .is_some_and(|view| {
                    !view["accounts"].as_array().is_some_and(|accounts| {
                        accounts.iter().any(|a| {
                            a["account_id"] == offer.account
                                && a["credential_id"] == offer.credential_id
                        })
                    })
                })
        {
            return Selection::of(Admission::Unavailable("malformed"));
        }
        let relay = self.clone();
        let session = session.to_owned();
        let scope = scope.cloned();
        let started = Instant::now();
        let after = after.map(str::to_owned);
        tokio::task::spawn_blocking(move || {
            let order = relay.order();
            if started.elapsed() >= Duration::from_millis(valid_for) {
                return Selection::of(Admission::Unavailable("expired"));
            }
            relay.commit_offer(
                &session,
                &question,
                previous,
                offer,
                paid_credits,
                scope.as_ref(),
                budget_hold.as_ref(),
                fence,
                after.as_deref(),
                now_ms.saturating_add(started.elapsed().as_millis() as u64),
                order,
            )
        })
        .await
        .unwrap_or_else(|_| Selection::of(Admission::Unavailable("store")))
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_offer(
        &self,
        session: &str,
        question: &ContinueRequest,
        mut previous: Admitted,
        offer: ContinueOffer,
        paid_credits: bool,
        scope: Option<&SessionScope>,
        budget_hold: Option<&PlacedHold>,
        fence: Option<SelectionFence>,
        after: Option<&str>,
        chosen_at: u64,
        order: std::sync::MutexGuard<'_, ()>,
    ) -> Selection {
        let mut order = Some(order);
        let run = &question.run_id;
        let stale = || Selection::of(Admission::Unavailable("stale_continuation"));
        let Some((current, evidence)) =
            self.exhausted_account(session, run, &previous.provider, &previous.model, after)
        else {
            return stale();
        };
        if current.id != previous.id
            || current.decision_id != previous.decision_id
            || evidence != question.exhausted
        {
            return stale();
        }
        use crate::runner::run_params::{ModelLimits, RoutedLimits};
        let limits = offer
            .limits
            .as_deref()
            .and_then(RoutedLimits::from_resolved)
            .map(|limits| ModelLimits {
                provider: &previous.provider,
                model: &previous.model,
                limits,
            });
        let committed_revision = match self.commit_selection(
            session,
            run,
            scope,
            budget_hold,
            Some(&offer.credential_id),
            limits,
            fence,
            || drop(order.take()),
        ) {
            Ok(revision) => revision,
            Err(why) => return Selection::of(Admission::Unavailable(why)),
        };
        let reopened = offer.credential_id == question.exhausted.credential_id;
        previous.account.account_id = offer.account;
        previous.account.credential_id = offer.credential_id;
        previous.account.paid_credits = paid_credits;
        previous.chosen_at = chosen_at;
        // The account changed under the same ID. Only a new plugin choice can offer it.
        previous.model_retirement = Default::default();
        previous.decision_id = Some(offer.decision_id);
        previous.gateway_attempt = None;
        // The original admission already served the run. Abandoning this offer must
        // not release that admission and its earlier reservations as unused.
        previous.used = true;
        self.store_starts();
        if !self.persist_observation(
            &previous,
            &question.selection_id,
            "admission_started",
            json!({"run_id": run, "served_account_id": previous.account.account_id,
                "credential_id": previous.account.credential_id}),
            false,
            admissions::Change::Continue(&previous),
        ) {
            return Selection::of(Admission::Unavailable("store"));
        }
        self.limited
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&previous.id);
        let mut admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let Some(record) = admissions.get_mut(&(session.into(), run.clone())) else {
            return stale();
        };
        record.held.retain(|a| a.id != previous.id);
        record.held.push(previous.clone());
        record.exhausted = None;
        record.prepaid = None;
        if reopened {
            let route = request_reports::Route::from(&previous);
            if record.limit_event.as_ref() == Some(&route) {
                record.limit_event = None;
            }
            self.request_reports
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .reopened(session, run, &route, chosen_at);
        }
        let mut latest = self.latest.lock().unwrap_or_else(|p| p.into_inner());
        if !latest
            .get(session)
            .is_some_and(|a| a.id == previous.id && a.run == *run)
        {
            return stale();
        }
        latest.insert(session.into(), previous.clone());
        let mut selection = Selection::of(Admission::Chosen(previous.account));
        selection.admission_id = Some(previous.id);
        selection.spend_revision = committed_revision;
        selection
    }
}

fn proof_report(after: &str, proof: &Value) -> Option<Value> {
    // The question carries routing's proof shape, not the plugin's report shape.
    let window = match proof["limit_window"].as_str() {
        Some("five_hour") => "5h",
        Some("seven_day") => "7d",
        Some("signed_out") => {
            // Routing takes suspension reports from the runner's gateway, not from plugins.
            tracing::warn!(target: "routing", "ignored a plugin's signed-out continuation proof");
            return None;
        }
        _ => {
            tracing::warn!(target: "routing", "ignored a continuation proof naming no known limit window");
            return None;
        }
    };
    if ["account", "credential_id"]
        .iter()
        .any(|key| proof[*key].as_str().is_none_or(str::is_empty))
    {
        tracing::warn!(target: "routing", "ignored a continuation proof without an account and credential ID");
        return None;
    }
    Some(json!({
        "outcome": "exhausted", "request_id": after,
        "account_id": proof["account"], "credential_id": proof["credential_id"],
        "window": window, "resets_at": proof["resets_at_ms"], "pool": proof["pool"],
        "retry_after_s": proof["retry_after_s"], "observed_at_ms": proof["observed_at_ms"],
        "started_at_ms": proof["started_at_ms"],
    }))
}

fn hold_placement_id(question: &ContinueRequest) -> &str {
    // Payer rows must match the owner's request_id for the original placement.
    // Routing places a new hold under the original admission id, never selection_id.
    // The `<admission_id>:continue-<n>` id only extends an already placed hold.
    &question.admission_id
}

fn refusal(code: String, detail: &Value, now_ms: u64) -> Selection {
    if code == NOT_READY {
        let mut selection = Selection::of(Admission::Unavailable("routing_away"));
        selection.not_ready_delay_ms = not_ready_delay(detail);
        return selection;
    }
    let mut selection = Selection::of(Admission::Refused(code.clone()));
    selection.refused = Some(code);
    selection.pool_reset = PoolReset::from_answer(detail);
    selection.refusal_reason = detail["reason"]
        .as_str()
        .filter(|reason| usable_provider_code(reason))
        .map(str::to_owned);
    selection.keys_withheld = detail["cause"] == KEYS_WITHHELD;
    (selection.retry_after_secs, selection.resets_at_ms) = refusal_timing(detail, now_ms);
    selection.limit_window = detail["limit_window"]
        .as_str()
        .filter(|window| usable_provider_code(window))
        .map(str::to_owned);
    selection.capacity = selection
        .refused
        .as_deref()
        .and_then(|code| CapacityRefusal::of(code, detail, now_ms));
    selection.saved_reset = selection.capacity.is_some() && waits_for_saved_reset(detail);
    selection
}
