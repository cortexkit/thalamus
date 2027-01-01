//! The account of a side question: asking for it, and what is said of it afterwards.

use super::*;

/// The account routing admitted for one fork attempt (llm-runner `fork_answer`), and the
/// routing module that admitted it, which its release goes to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkAdmitted {
    pub admission_id: String,
    pub module: String,
    pub account: Choice,
    pub budget_hold: Option<PlacedHold>,
    /// Routing's `service_tier_chosen`, absent when it chose the standard tier.
    pub service_tier: Option<String>,
    pub(crate) decision_lease_until_ms: Option<u64>,
}

/// What routing answered a fork attempt's account request.
#[derive(Clone, Debug, PartialEq, Eq)]
// The caller takes the admitted record directly, without allocating a box on success.
#[allow(clippy::large_enum_variant)]
pub(crate) enum ForkAdmission {
    /// Routing admitted an account; the caller still compares it with the head's.
    Admitted(ForkAdmitted),
    /// Routing refused, with its refusal: the code, and what its `detail` says.
    Refused(Value),
    /// Routing was asked but gave no usable answer: why.
    Unavailable(&'static str),
    /// No routing module chooses accounts here.
    NoRouter,
}

/// A fork's own account request: the head's frozen route and account, under the fork's
/// own conversation key and admission id (llm-runner `fork_answer.routing_keys`).
pub(crate) struct ForkAccountRequest<'a> {
    pub fork_id: &'a str,
    pub run_id: &'a str,
    pub head_session: &'a str,
    pub provider: &'a str,
    pub model: &'a str,
    pub conversation_key: &'a str,
    pub admission_id: &'a str,
    /// The head's account. `None` when the module doesn't know it, as after its own restart
    /// for a head that hasn't run since: routing then chooses.
    pub requested: Option<&'a Choice>,
}

impl Relay {
    /// The account routing admitted last for session `session`, with the provider and
    /// model it was admitted for: what a fork prepared now pins as the head's account.
    pub fn latest_admission(&self, session: &str) -> Option<(Choice, String, String)> {
        self.latest
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session)
            .map(|admitted| {
                (
                    admitted.account.clone(),
                    admitted.provider.clone(),
                    admitted.model.clone(),
                )
            })
    }

    /// Ask routing for one fork attempt's account (llm-runner `fork_answer.routing_admission`).
    /// The request names the head's frozen provider and model and asks for the head's
    /// account using `fork_of` when routing supports it and the parent's admission is
    /// known in memory. Otherwise the unchanged `requested_account` hint is sent, and
    /// routing may answer another account: the caller compares before any model call.
    /// `hold_wait_max_s` is 0, since a fork never waits out a held
    /// account, and no decision or parent conversation is named. A fork's admission is
    /// released with [`Relay::fork_release`], never by a head's run. A refused attempt
    /// does not wait for selection; it takes back its own unresolved question.
    #[cfg(test)]
    pub(crate) async fn fork_account_for(
        self: &Arc<Self>,
        request: ForkAccountRequest<'_>,
    ) -> ForkAdmission {
        self.fork_account_for_until(request, None, None).await
    }

    pub(crate) async fn fork_account_for_until(
        self: &Arc<Self>,
        request: ForkAccountRequest<'_>,
        until: Option<tokio::time::Instant>,
        decision: Option<&str>,
    ) -> ForkAdmission {
        let mut fork_of = false;
        let mut question = None;
        let started = tokio::time::Instant::now();
        let deadline = until.map_or(started + TIMEOUT, |at| at.min(started + VERDICT_WAIT));
        let target = tokio::time::timeout_at(deadline, async {
            let (module, mut capabilities) =
                self.provider.target().await.map_err(|why| match why {
                    Undiscovered::NoRouter => AccountForError::NoRouter,
                    Undiscovered::Unavailable => AccountForError::Unavailable,
                })?;
            if capabilities.is_none() {
                capabilities =
                    tokio::time::timeout(WARM_HINT_WAIT, self.provider.wait_capabilities(&module))
                        .await
                        .ok()
                        .flatten();
            }
            let parent = capabilities
                .as_ref()
                .filter(|_| decision.is_none())
                .and_then(|names| {
                    if !names.contains(cortexkit_role_routing::capabilities::ACCOUNT_FORK_OF) {
                        return None;
                    }
                    self.latest
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .get(request.head_session)
                        .filter(|parent| {
                            parent.module == module
                                && parent.provider == request.provider
                                && parent.model == request.model
                        })
                        .map(|parent| {
                            (
                                parent.id.clone(),
                                parent.head_turn
                                    && names.contains(
                                        cortexkit_role_routing::capabilities::ACCOUNT_HEAD_TURN,
                                    ),
                            )
                        })
                });
            let mut params = fork_account_params(&request);
            if let Some(decision) = decision {
                params.as_object_mut().unwrap().remove("requested_account");
                params["decision_id"] = json!(decision);
            }
            if let Some((admission_id, head_turn)) = parent {
                params.as_object_mut().unwrap().remove("requested_account");
                params["fork_of"] = json!({"admission_id": admission_id});
                if head_turn {
                    params["head_turn"] = json!(true);
                }
                fork_of = true;
            }
            if capabilities
                .as_ref()
                .is_none_or(|names| names.contains(account_release::KIND))
            {
                question = account_release::Question::sent(
                    self,
                    (request.head_session, request.run_id),
                    request.admission_id,
                    &module,
                    deadline,
                    true,
                );
            }
            Ok::<_, AccountForError>((module, params))
        })
        .await;
        let result = match target {
            Ok(Ok((module, params))) => self
                .ask_fork_route(
                    request.head_session,
                    &module,
                    params,
                    deadline,
                    until.map(|at| {
                        at.min(started + Duration::from_millis(crate::runner::spend_wait::BOUND_MS))
                    }),
                )
                .await
                .map(|answer| {
                    answer
                        .map(|answer| (module, answer))
                        .map_err(CallFailure::into_account_error)
                }),
            Ok(Err(error)) => Ok(Err(error)),
            Err(error) => Err(error),
        };
        let unanswered = account_release::unanswered(&result);
        let answer = match result {
            Ok(Ok((_, answer)))
                if decision.is_some()
                    && answer["reason"]["decision_id"].as_str().is_some()
                    && answer["reason"]["decision_id"].as_str() != decision =>
            {
                ForkAdmission::Refused(json!({"code":"unknown_decision"}))
            }
            Ok(Ok((_, answer)))
                if !matches_account_answer(&answer, request.admission_id, decision) =>
            {
                ForkAdmission::Unavailable("malformed")
            }
            Ok(Ok((module, answer))) => {
                let account = &answer["account"];
                match (
                    account["account_id"].as_str(),
                    account["credential_id"].as_str(),
                    PlacedHold::from_answer(&answer, request.admission_id, None),
                ) {
                    (Some(account_id), Some(credential_id), Ok(budget_hold)) => {
                        ForkAdmission::Admitted(ForkAdmitted {
                            admission_id: request.admission_id.to_owned(),
                            module,
                            account: Choice {
                                account_id: account_id.to_owned(),
                                credential_id: credential_id.to_owned(),
                                paid_credits: answer["paid_credits"] == true,
                                method: account["method"].as_str().map(str::to_owned),
                                provider: account["provider"].as_str().map(str::to_owned),
                            },
                            service_tier: answer["service_tier_chosen"].as_str().map(str::to_owned),
                            decision_lease_until_ms: decision
                                .and_then(|_| answer["pin"]["lease_valid_until_ms"].as_u64()),
                            budget_hold,
                        })
                    }
                    _ => ForkAdmission::Unavailable("malformed"),
                }
            }
            Ok(Err(AccountForError::Refused(error)))
                if !fork_of && error["code"] == "account_selection_disabled" =>
            {
                ForkAdmission::NoRouter
            }
            Ok(Err(AccountForError::Refused(error))) => match error["code"].as_str() {
                Some(_) => ForkAdmission::Refused(error),
                None => ForkAdmission::Unavailable("unreachable"),
            },
            Ok(Err(AccountForError::NoRouter)) => ForkAdmission::NoRouter,
            Ok(Err(AccountForError::Unavailable)) => ForkAdmission::Unavailable("unreachable"),
            Ok(Err(AccountForError::Away { .. })) => ForkAdmission::Unavailable("routing_away"),
            Err(_) => ForkAdmission::Unavailable("timeout"),
        };
        let kind = match &answer {
            ForkAdmission::Admitted(_) => "admitted",
            ForkAdmission::Refused(error) => error["code"].as_str().unwrap_or("refused"),
            ForkAdmission::Unavailable(reason) => reason,
            ForkAdmission::NoRouter => "no_router",
        };
        if let Some(question) = question {
            if matches!(answer, ForkAdmission::Admitted(_)) {
                question.admitted();
            } else {
                let refused_with_card = matches!(&answer, ForkAdmission::Refused(body)
                    if body["code"] == cortexkit_role_budget::SPEND_LIMIT_REACHED
                       && body["detail"]["card_id"].is_string())
                    || (until.is_some()
                        && matches!(&answer, ForkAdmission::Refused(body)
                        if body["code"] == crate::runner::spend_wait::UNAVAILABLE));
                question
                    .finish(
                        unanswered
                            || refused_with_card
                            || matches!(
                                kind,
                                "malformed" | "account_hold" | "account_limit_exhausted"
                            ),
                        unanswered,
                    )
                    .await;
            }
        }
        if matches!(&answer, ForkAdmission::Refused(error)
            if error["code"] == "invalid_request" && error["detail"]["field"] == "fork_of")
        {
            tracing::warn!(target: "routing", fork = request.fork_id,
                admission_id = request.admission_id, fork_of, routing_answer = kind,
                "routing refused the fork's parent admission");
        } else {
            tracing::info!(target: "routing", fork = request.fork_id,
                admission_id = request.admission_id, fork_of, routing_answer = kind,
                "routing answered a fork admission");
        }
        answer
    }

    /// Release a fork attempt's admission `admission_id`, which routing module `module`
    /// made for the fork attempt's run `run_id`: `route.account_observe` `run_finished`,
    /// as a head run's admissions are released when the run ends.
    pub(crate) fn fork_release(&self, module: &str, admission_id: &str, run_id: &str) {
        self.finish_fork_admission(module, admission_id, run_id, false);
    }

    pub(crate) fn fork_unused(&self, module: &str, admission_id: &str, run_id: &str) {
        self.finish_fork_admission(module, admission_id, run_id, true);
    }

    /// The provider's word on the account a fork attempt was sent on, under that attempt's
    /// own admission. It is never a report of the head's session: such a report is dropped
    /// once the head's run has ended, and would otherwise change what the head's run is
    /// waiting for or how it ends.
    pub(crate) fn fork_observe(
        &self,
        module: &str,
        admission_id: &str,
        run_id: &str,
        step: u64,
        event: ForkAccountEvent,
    ) {
        let _order = self.order();
        let (kind, fields, answered) = match event {
            ForkAccountEvent::Exhausted {
                limit_window,
                pool,
                resets_at_ms,
            } => {
                let mut fields = json!({});
                if let Some(window) = limit_window {
                    fields["limit_window"] = json!(window);
                }
                if let Some(pool) = pool {
                    fields["pool"] = json!(pool);
                }
                if let Some(at_ms) = resets_at_ms {
                    fields["resets_at_ms"] = json!(at_ms);
                    fields["resets_at_source"] = json!(ResetSource::Body.as_str());
                }
                ("account_limit_exhausted", fields, false)
            }
            ForkAccountEvent::Backoff {
                account_id,
                credential_id,
                retry_at_ms,
            } => {
                let understood = self.provider.capabilities(module).is_some_and(|names| {
                    names.contains(cortexkit_role_routing::capabilities::OBSERVE_BACKOFF)
                });
                if !understood {
                    return;
                }
                (
                    "transient_backoff",
                    json!({"run_id": run_id, "served_account_id": account_id,
                        "credential_id": credential_id, "retry_at_ms": retry_at_ms}),
                    true,
                )
            }
            ForkAccountEvent::SignedOut => ("signed_out", json!({}), true),
        };
        tracing::info!(target: "routing", admission_id, kind,
            "a fork's request says something of its account; routing is told");
        self.store_starts();
        self.persist_observation(
            &fork_admission(module, admission_id, run_id),
            &step.to_string(),
            kind,
            fields,
            answered,
            admissions::Change::None,
        );
        // Only a run's own release reads these marks.
        self.limited
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(admission_id);
    }

    fn finish_fork_admission(&self, module: &str, admission_id: &str, run_id: &str, unused: bool) {
        let _order = self.order();
        let admitted = fork_admission(module, admission_id, run_id);
        self.store_starts();
        if unused {
            self.observe_unused(&admitted);
        } else {
            self.observe(&admitted, "end", "run_finished", json!({"run_id": run_id}));
        }
    }
}

/// What a provider's answer to a fork's request says of the account it went out on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ForkAccountEvent {
    Exhausted {
        limit_window: Option<&'static str>,
        pool: Option<String>,
        resets_at_ms: Option<u64>,
    },
    Backoff {
        account_id: String,
        credential_id: String,
        retry_at_ms: u64,
    },
    /// The provider suspended the login or wants it verified.
    SignedOut,
}

/// A fork attempt's admission as an observation names it: nothing of it is kept here.
fn fork_admission(module: &str, admission_id: &str, run_id: &str) -> Admitted {
    Admitted {
        gateway_attempt: None,
        id: admission_id.to_owned(),
        chosen_at: 0,
        used: false,
        awaiting_model_request: false,
        model_retirement: Default::default(),
        side: false,
        head_turn: false,
        account: Choice {
            account_id: String::new(),
            credential_id: String::new(),
            paid_credits: false,
            method: None,
            provider: None,
        },
        decision_id: None,
        decision_lease_until_ms: None,
        run: run_id.to_owned(),
        session: None,
        provider: String::new(),
        model: String::new(),
        module: module.to_owned(),
        origin: None,
    }
}

/// The `route.account_for` parameters of a fork attempt's account request.
fn fork_account_params(request: &ForkAccountRequest<'_>) -> Value {
    let mut params = json!({
        "provider": request.provider,
        "model": request.model,
        "conversation_key": request.conversation_key,
        "admission_id": request.admission_id,
        "hold_wait_max_s": 0,
    });
    if let Some(requested) = request.requested {
        params["requested_account"] = json!({
            "account_id": requested.account_id,
            "credential_id": requested.credential_id,
        });
    }
    params
}
